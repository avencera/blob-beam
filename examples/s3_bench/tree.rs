//! The input tree: a deterministic, incompressible copy of a measured release's file mix,
//! written in parallel, with every object's BLAKE3, CRC32C and CRC-64/NVME computed from the bytes as
//! they are written (no read-back)
//!
//! Sizes come from a real release's ~155 GiB tree as staged on 2026-12-01 (9,213 files,
//! 154.9 GiB): the exact sizes of its 3 split files, 5 large and 8 medium files, its 12 largest
//! small files, and the size quantiles of its other 9,185 small files

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use blake3::hazmat::{ChainingValue, HasherExt, Mode, left_subtree_len, merge_subtrees_non_root};
use blob_beam::checksum::{Crc32c, Crc64Nvme};
use blob_beam::types::ByteSize;
use blob_beam::types::SafeRelPath;
use clap::{Args, ValueEnum};
use eyre::{Result, WrapErr, bail, ensure};
use serde::{Deserialize, Serialize};

/// The largest block one worker generates and hashes at once
const MAX_BLOCK: u64 = 64 << 20;

/// Files over 64 MiB, by path and exact size: 3 split files, then 5 large and 8 medium
const LARGE_FILES: [(&str, u64); 16] = [
    ("split/a.bin", 59_931_228_816),
    ("split/b.bin", 39_486_307_709),
    ("split/c.bin", 33_371_012_415),
    ("large/01.bin", 18_016_681_767),
    ("large/02.bin", 4_259_178_030),
    ("large/03.bin", 3_818_756_880),
    ("large/04.bin", 2_370_397_537),
    ("large/05.bin", 2_025_836_530),
    ("medium/01.bin", 514_313_740),
    ("medium/02.bin", 370_156_772),
    ("medium/03.bin", 361_135_403),
    ("medium/04.bin", 350_404_439),
    ("medium/05.bin", 195_347_974),
    ("medium/06.bin", 152_643_080),
    ("medium/07.bin", 96_800_052),
    ("medium/08.bin", 82_976_227),
];

/// The 12 largest files under 64 MiB, which the quantiles below would smear
const SMALL_TAIL: [u64; 12] = [
    1_048_576, 1_483_657, 2_848_128, 2_848_128, 2_903_404, 3_408_403, 18_352_009, 24_200_118,
    25_550_344, 35_705_742, 61_726_776, 61_726_776,
];

/// Sizes of the other small files at every half percentile (0%, 0.5%, ..., 100%)
const SMALL_QUANTILES: [u64; 201] = [
    159, 11010, 22477, 29157, 35579, 40236, 44009, 46852, 49664, 51797, 53643, 54986, 56357, 57516,
    58643, 59881, 60841, 61733, 62543, 63096, 63748, 64291, 64960, 65537, 66098, 66649, 67071,
    67452, 67815, 68187, 68518, 68778, 69086, 69368, 69599, 69850, 70074, 70230, 70393, 70567,
    70753, 70918, 71060, 71197, 71322, 71468, 71575, 71695, 71825, 71926, 72021, 72115, 72224,
    72340, 72458, 72589, 72696, 72808, 72921, 73036, 73133, 73216, 73323, 73422, 73510, 73601,
    73685, 73784, 73877, 73963, 74028, 74115, 74192, 74272, 74347, 74402, 74488, 74573, 74640,
    74701, 74781, 74850, 74918, 74975, 75038, 75092, 75157, 75226, 75288, 75346, 75402, 75451,
    75508, 75568, 75622, 75695, 75744, 75801, 75870, 75919, 75980, 76022, 76079, 76121, 76165,
    76215, 76260, 76304, 76344, 76397, 76438, 76482, 76532, 76587, 76635, 76680, 76724, 76767,
    76812, 76855, 76891, 76936, 76972, 77021, 77070, 77107, 77146, 77191, 77232, 77280, 77314,
    77361, 77395, 77438, 77470, 77513, 77552, 77587, 77633, 77680, 77736, 77779, 77818, 77854,
    77901, 77944, 77980, 78021, 78053, 78093, 78142, 78192, 78228, 78254, 78293, 78338, 78378,
    78419, 78466, 78524, 78571, 78620, 78659, 78703, 78757, 78812, 78864, 78910, 78970, 79027,
    79086, 79153, 79204, 79259, 79300, 79356, 79418, 79476, 79538, 79595, 79674, 79745, 79840,
    79924, 80020, 80114, 80225, 80332, 80431, 80562, 80688, 80825, 80957, 81135, 81355, 81566,
    81772, 82101, 82503, 83041, 163951,
];

/// Small files in the release, tail included
pub const SMALL_FILES: usize = 9_197;

/// `gen` arguments
#[derive(Args, Debug)]
pub struct GenArgs {
    /// Directory the tree is written into (created; must be empty or missing)
    #[arg(long)]
    pub root: PathBuf,
    /// Where the manifest goes (outside the tree, so it is never uploaded)
    #[arg(long)]
    pub manifest: PathBuf,
    /// Seed for every byte
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Multiplies every file over 64 MiB and the small-file tail (1 for the full 154.9 GiB)
    #[arg(long, default_value_t = 1.0)]
    pub scale: f64,
    /// Small files (12 tail files plus quantile draws)
    #[arg(long, default_value_t = SMALL_FILES)]
    pub small_files: usize,
    /// Files above this many bytes are staged as `<name>.part-NNNN` objects of this size; a
    /// multiple of 1 KiB
    #[arg(long, default_value = "24GiB")]
    pub split_bytes: ByteSize,
    /// Writer threads [default: every core]
    #[arg(long)]
    pub threads: Option<usize>,
}

/// Which of the tree's files a run uploads
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum FileSet {
    /// Every file
    #[default]
    All,
    /// The release's 16 files over 64 MiB (split, large and medium) and none of its small
    /// files, at any `--scale`
    Large,
    /// Fixed file for the single-stream and staged-shard comparison
    Probe,
}

impl FileSet {
    /// Whether the set holds `file`
    pub fn includes(self, file: &ExpectedFile) -> bool {
        match self {
            Self::All => true,
            Self::Large => file.large,
            Self::Probe => file.path == "large/02.bin",
        }
    }
}

/// One file of the tree, with what a tool that uploads it as one object must store
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpectedFile {
    /// Path relative to the tree's root
    pub path: String,
    /// Size in bytes
    pub size: u64,
    /// The whole file's CRC-64/NVME, base64 as S3 reports it
    pub crc64nvme: String,
    /// Stored bytes, absent only from older S3 manifests
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crc32c: Option<Crc32c>,
    /// One of the release's files over 64 MiB, whatever its size at this `--scale`
    pub large: bool,
}

/// One object the tree stages as, with what its metadata must say
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpectedObject {
    /// Key relative to the staged prefix
    pub key: String,
    /// The path of the file it stages
    pub file: String,
    /// Size in bytes
    pub size: u64,
    /// `x-amz-meta-blake3`
    pub blake3: String,
    /// The object's CRC-64/NVME, base64 as S3 reports it
    pub crc64nvme: String,
    /// Stored bytes, absent only from older S3 manifests
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crc32c: Option<Crc32c>,
    /// `x-amz-meta-whole-blake3`, on split parts
    pub whole_blake3: Option<String>,
    /// `x-amz-meta-whole-parts`, on split parts
    pub whole_parts: Option<u64>,
}

/// What `gen` wrote
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// The seed
    pub seed: u64,
    /// The split threshold the objects assume
    pub split_bytes: u64,
    /// Every file written, by path
    pub files: Vec<ExpectedFile>,
    /// Bytes written
    pub total_bytes: u64,
    /// Every object, by key
    pub objects: Vec<ExpectedObject>,
}

impl Manifest {
    /// Reads a manifest
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read(path).wrap_err_with(|| format!("reading {}", path.display()))?;
        let manifest: Self = serde_json::from_slice(&text)
            .wrap_err_with(|| format!("parsing {}", path.display()))?;
        manifest.check_layout()?;
        Ok(manifest)
    }

    fn check_layout(&self) -> Result<()> {
        ensure!(
            self.split_bytes > 0 && !self.files.is_empty(),
            "empty manifest or split size"
        );
        let mut objects: BTreeMap<_, _> = self.objects.iter().map(|o| (&o.key, o)).collect();
        ensure!(
            objects.len() == self.objects.len(),
            "duplicate manifest key"
        );
        let mut bytes = 0u64;
        for file in &self.files {
            file.path.parse::<SafeRelPath>()?;
            bytes = bytes
                .checked_add(file.size)
                .ok_or_else(|| eyre::eyre!("manifest size overflow"))?;
            ensure!(
                file.size.div_ceil(self.split_bytes) <= MAX_SPLIT_OBJECTS,
                "too many parts"
            );
            let parts = objects_of(&file.path, file.size, self.split_bytes);
            let count = (parts.len() > 1).then_some(parts.len() as u64);
            let mut whole = None;
            let mut crc = file.crc32c.map(|_| Crc32c::of(&[]));
            for (key, _, size) in parts {
                let o = objects
                    .remove(&key)
                    .ok_or_else(|| eyre::eyre!("missing or repeated {key}"))?;
                ensure!(
                    o.file == file.path
                        && o.size == size
                        && o.whole_parts == count
                        && o.whole_blake3.is_some() == count.is_some()
                        && o.crc32c.is_some() == file.crc32c.is_some(),
                    "inconsistent manifest entry for {key}"
                );
                if let Some(hash) = &o.whole_blake3 {
                    ensure!(
                        whole.get_or_insert(hash) == &hash,
                        "inconsistent whole BLAKE3"
                    );
                }
                crc = crc.zip(o.crc32c).map(|(a, b)| a.combine(b, size));
            }
            ensure!(crc == file.crc32c, "inconsistent file CRC32C");
        }
        ensure!(
            objects.is_empty() && bytes == self.total_bytes,
            "inconsistent manifest totals"
        );
        Ok(())
    }

    /// Binds independent checks to the same input manifest
    pub fn fingerprint(&self) -> Result<String> {
        Ok(blake3::hash(&serde_json::to_vec(self)?)
            .to_hex()
            .to_string())
    }

    /// The files in `set`, by path
    pub fn files_in(&self, set: FileSet) -> BTreeMap<&str, &ExpectedFile> {
        self.files
            .iter()
            .filter(|file| set.includes(file))
            .map(|file| (file.path.as_str(), file))
            .collect()
    }

    /// The staged objects of the files in `set`
    pub fn objects_in(&self, set: FileSet) -> Result<Vec<&ExpectedObject>> {
        let files: BTreeMap<&str, &ExpectedFile> =
            self.files.iter().map(|f| (f.path.as_str(), f)).collect();
        let mut objects = Vec::new();
        for object in &self.objects {
            let Some(file) = files.get(object.file.as_str()) else {
                bail!(
                    "{} stages {}, which the manifest does not list",
                    object.key,
                    object.file
                );
            };
            if set.includes(file) {
                objects.push(object);
            }
        }
        Ok(objects)
    }
}

/// Measure both hashes on private, prefilled buffers without storage I/O
pub fn hash_rate() -> Result<serde_json::Value> {
    use std::hint::black_box;
    let threads = std::thread::available_parallelism()?.get();
    let buffers: Vec<_> = (0..threads)
        .map(|i| {
            let mut data = vec![0u8; 16 << 20];
            fill(&mut data, i as u64);
            data
        })
        .collect();
    let mut rates = BTreeMap::new();
    for algorithm in ["crc32c", "blake3", "both"] {
        let start = Instant::now();
        std::thread::scope(|scope| {
            for data in &buffers {
                scope.spawn(move || {
                    for _ in 0..128 {
                        if algorithm != "blake3" {
                            black_box(Crc32c::of(black_box(data)));
                        }
                        if algorithm != "crc32c" {
                            black_box(blake3::hash(black_box(data)));
                        }
                    }
                });
            }
        });
        rates.insert(
            algorithm,
            threads as f64 * 2.0 / start.elapsed().as_secs_f64(),
        );
    }
    Ok(serde_json::json!({"threads":threads,"gib_per_sec":rates}))
}

/// One file to write
#[derive(Clone, Debug)]
struct FileSpec {
    rel: String,
    size: u64,
    seed: u64,
    large: bool,
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn name_seed(seed: u64, rel: &str) -> u64 {
    // FNV-1a over the path, so a file's bytes depend only on the seed and its own name
    let fnv = rel.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    splitmix(seed ^ splitmix(fnv))
}

/// Fills `buf` with wyrand output: incompressible and several GB/s per core
fn fill(buf: &mut [u8], seed: u64) {
    let mut state = seed;
    let mut next = || {
        state = state.wrapping_add(0xa076_1d64_78bd_642f);
        let t = u128::from(state) * u128::from(state ^ 0xe703_7ed1_a0b4_28db);
        ((t >> 64) as u64) ^ (t as u64)
    };
    let (words, rest) = buf.as_chunks_mut::<8>();
    for word in words {
        *word = next().to_le_bytes();
    }
    let len = rest.len();
    rest.copy_from_slice(&next().to_le_bytes()[..len]);
}

/// The release mix at `scale`, with `small_files` small files
fn release_mix(seed: u64, scale: f64, small_files: usize) -> Vec<FileSpec> {
    let scaled = |size: u64| ((size as f64 * scale).round() as u64).max(1);
    let mut files: Vec<FileSpec> = LARGE_FILES
        .iter()
        .map(|&(rel, size)| FileSpec {
            rel: rel.to_string(),
            size: scaled(size),
            seed: name_seed(seed, rel),
            large: true,
        })
        .collect();
    let tail = SMALL_TAIL.len().min(small_files);
    for (index, &size) in SMALL_TAIL[..tail].iter().enumerate() {
        let rel = format!("small/tail-{index:02}.bin");
        files.push(FileSpec {
            size: scaled(size),
            seed: name_seed(seed, &rel),
            large: false,
            rel,
        });
    }
    let mut draw = splitmix(seed ^ 0x5eed);
    for index in 0..small_files - tail {
        draw = splitmix(draw);
        // a uniform point between two neighboring half-percentile sizes
        let at = (draw >> 11) as f64 / (1u64 << 53) as f64 * 200.0;
        let lo = at.floor() as usize;
        let frac = at - lo as f64;
        let (a, b) = (SMALL_QUANTILES[lo] as f64, SMALL_QUANTILES[lo + 1] as f64);
        let rel = format!("small/{index:05}.bin");
        files.push(FileSpec {
            size: (a + (b - a) * frac).round() as u64,
            seed: name_seed(seed, &rel),
            large: false,
            rel,
        });
    }
    files
}

/// The most `.part-NNNN` objects one file may split into (four digits)
pub const MAX_SPLIT_OBJECTS: u64 = 9_999;

/// The objects one file stages as in the staged layout: `(key, offset, len)`
pub(crate) fn objects_of(rel: &str, size: u64, split: u64) -> Vec<(String, u64, u64)> {
    if size <= split {
        return vec![(rel.to_string(), 0, size)];
    }
    (0..size.div_ceil(split))
        .map(|index| {
            let offset = index * split;
            (
                format!("{rel}.part-{index:04}"),
                offset,
                split.min(size - offset),
            )
        })
        .collect()
}

/// What hashing one block gives: its subtree hash at its offset in the file and in its object
/// (each the plain root hash when the block is the whole file or object), and its CRC
#[derive(Clone, Copy)]
struct BlockHash {
    file: [u8; 32],
    object: [u8; 32],
    crc: Crc64Nvme,
    castagnoli: Crc32c,
}

/// The hash of one block in a hashed input of `total` bytes: the root hash when the block is
/// the whole input, else its chaining value at `offset`
fn block_hash(bytes: &[u8], offset: u64, total: u64) -> [u8; 32] {
    if offset == 0 && bytes.len() as u64 == total {
        return *blake3::hash(bytes).as_bytes();
    }
    let mut hasher = blake3::Hasher::new();
    hasher.set_input_offset(offset);
    hasher.update(bytes);
    hasher.finalize_non_root()
}

/// Merges the chaining values of an input's equal power-of-two blocks (the last possibly
/// short) into its root hash, splitting where BLAKE3's own tree splits
fn root_of(blocks: &[[u8; 32]], len: u64, block: u64) -> [u8; 32] {
    fn node(blocks: &[ChainingValue], len: u64, block: u64) -> ChainingValue {
        if blocks.len() == 1 {
            return blocks[0];
        }
        let left = left_subtree_len(len);
        let split = (left / block) as usize;
        merge_subtrees_non_root(
            &node(&blocks[..split], left, block),
            &node(&blocks[split..], len - left, block),
            Mode::Hash,
        )
    }
    if blocks.len() == 1 {
        return blocks[0];
    }
    let left = left_subtree_len(len);
    let split = (left / block) as usize;
    *blake3::hazmat::merge_subtrees_root(
        &node(&blocks[..split], left, block),
        &node(&blocks[split..], len - left, block),
        Mode::Hash,
    )
    .as_bytes()
}

fn hex(bytes: &[u8; 32]) -> String {
    blake3::Hash::from_bytes(*bytes).to_hex().to_string()
}

/// One unit of work: a block of a file
struct Unit {
    file: usize,
    block: u64,
}

/// Writes the tree and returns its manifest
pub fn generate(args: &GenArgs) -> Result<Manifest> {
    let split = args.split_bytes.0;
    ensure!(
        split >= 1024 && split.is_multiple_of(1024),
        "--split-bytes must be a positive multiple of 1 KiB"
    );
    ensure!(
        args.scale > 0.0 && args.scale.is_finite(),
        "--scale must be positive"
    );
    if args.root.exists() && std::fs::read_dir(&args.root)?.next().is_some() {
        bail!("{} is not empty", args.root.display());
    }
    // blocks are aligned power-of-two subtrees of both the file and each split object
    let block = MAX_BLOCK.min(1 << split.trailing_zeros());
    let specs = release_mix(args.seed, args.scale, args.small_files);
    // refuse before writing anything a tree that `upload` could not stage
    if let Some(spec) = specs
        .iter()
        .find(|spec| spec.size.div_ceil(split) > MAX_SPLIT_OBJECTS)
    {
        bail!(
            "{} would need {} split objects, over {MAX_SPLIT_OBJECTS}",
            spec.rel,
            spec.size.div_ceil(split)
        );
    }
    let total_bytes: u64 = specs.iter().map(|spec| spec.size).sum();

    let mut paths = Vec::with_capacity(specs.len());
    for spec in &specs {
        let path = args.root.join(&spec.rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .wrap_err_with(|| format!("creating {}", parent.display()))?;
        }
        if spec.size > block {
            File::create(&path)
                .and_then(|file| file.set_len(spec.size))
                .wrap_err_with(|| format!("creating {}", path.display()))?;
        }
        paths.push(path);
    }
    // largest files first, so the split files never start last
    let mut order: Vec<usize> = (0..specs.len()).collect();
    order.sort_by_key(|&index| std::cmp::Reverse(specs[index].size));
    let units: Vec<Unit> = order
        .iter()
        .flat_map(|&file| {
            (0..specs[file].size.div_ceil(block).max(1)).map(move |block| Unit { file, block })
        })
        .collect();
    let hashes: Vec<Mutex<BTreeMap<u64, BlockHash>>> =
        specs.iter().map(|_| Mutex::new(BTreeMap::new())).collect();

    let threads = args
        .threads
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(8, usize::from))
        .max(1);
    let next = AtomicUsize::new(0);
    let written = AtomicU64::new(0);
    let done = AtomicBool::new(false);
    let failed: Mutex<Option<eyre::Report>> = Mutex::new(None);
    let started = Instant::now();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut last = Instant::now();
            while !done.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(200));
                if last.elapsed() >= Duration::from_secs(5) {
                    last = Instant::now();
                    let bytes = written.load(Ordering::Relaxed);
                    eprintln!(
                        "gen: {:.1} of {:.1} GiB in {:.0}s ({:.2} GB/s)",
                        bytes as f64 / (1u64 << 30) as f64,
                        total_bytes as f64 / (1u64 << 30) as f64,
                        started.elapsed().as_secs_f64(),
                        bytes as f64 / 1e9 / started.elapsed().as_secs_f64()
                    );
                }
            }
        });
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    let mut buf = vec![0u8; block as usize];
                    loop {
                        if failed.lock().expect("lock").is_some() {
                            return;
                        }
                        let Some(unit) = units.get(next.fetch_add(1, Ordering::Relaxed)) else {
                            return;
                        };
                        let spec = &specs[unit.file];
                        let result = write_block(
                            spec,
                            &paths[unit.file],
                            unit.block,
                            block,
                            split,
                            &mut buf,
                        );
                        match result {
                            Ok(hash) => {
                                let len = (spec.size - unit.block * block).min(block);
                                written.fetch_add(len, Ordering::Relaxed);
                                hashes[unit.file]
                                    .lock()
                                    .expect("lock")
                                    .insert(unit.block, hash);
                            }
                            Err(err) => {
                                failed.lock().expect("lock").get_or_insert(err);
                                return;
                            }
                        }
                    }
                })
            })
            .collect();
        for worker in workers {
            let _ = worker.join();
        }
        done.store(true, Ordering::Relaxed);
    });
    if let Some(err) = failed.into_inner().expect("lock") {
        return Err(err);
    }
    let secs = started.elapsed().as_secs_f64();
    eprintln!(
        "gen: wrote {} files, {:.1} GiB in {secs:.1}s ({:.2} GB/s) with {threads} threads",
        specs.len(),
        total_bytes as f64 / (1u64 << 30) as f64,
        total_bytes as f64 / 1e9 / secs
    );

    let mut objects = Vec::new();
    let mut files = Vec::with_capacity(specs.len());
    for (spec, hashes) in specs.iter().zip(hashes) {
        let hashes: Vec<BlockHash> = hashes.into_inner().expect("lock").into_values().collect();
        let whole = root_of(
            &hashes.iter().map(|hash| hash.file).collect::<Vec<_>>(),
            spec.size,
            block,
        );
        let parts = objects_of(&spec.rel, spec.size, split);
        let count = parts.len() as u64;
        for (key, offset, len) in parts {
            let first = (offset / block) as usize;
            let blocks = &hashes[first..first + len.div_ceil(block).max(1) as usize];
            let crc = crc_of(blocks, len, block);
            let object = root_of(
                &blocks.iter().map(|hash| hash.object).collect::<Vec<_>>(),
                len,
                block,
            );
            let split_part = count > 1;
            objects.push(ExpectedObject {
                key,
                file: spec.rel.clone(),
                size: len,
                blake3: hex(&object),
                crc64nvme: crc.0.to_base64(),
                crc32c: Some(crc.1),
                whole_blake3: split_part.then(|| hex(&whole)),
                whole_parts: split_part.then_some(count),
            });
        }
        let (nvme, castagnoli) = crc_of(&hashes, spec.size, block);
        files.push(ExpectedFile {
            path: spec.rel.clone(),
            size: spec.size,
            crc64nvme: nvme.to_base64(),
            crc32c: Some(castagnoli),
            large: spec.large,
        });
    }
    objects.sort_by(|a, b| a.key.cmp(&b.key));
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let manifest = Manifest {
        seed: args.seed,
        split_bytes: split,
        files,
        total_bytes,
        objects,
    };
    let mut out = File::create(&args.manifest)
        .wrap_err_with(|| format!("creating {}", args.manifest.display()))?;
    serde_json::to_writer(&mut out, &manifest)?;
    out.flush()?;
    Ok(manifest)
}

/// `link` arguments
#[derive(Args, Debug)]
pub struct LinkArgs {
    /// The manifest `gen` wrote
    #[arg(long)]
    pub manifest: PathBuf,
    /// The tree `gen` wrote
    #[arg(long)]
    pub root: PathBuf,
    /// The files to link
    #[arg(long, value_enum)]
    pub files: FileSet,
    /// Directory the links go into, at the same relative paths (created; must be empty or
    /// missing)
    #[arg(long)]
    pub out: PathBuf,
}

/// What `link` made
#[derive(Debug, Serialize)]
pub struct LinkReport {
    /// The set linked
    pub files: FileSet,
    /// Files linked
    pub count: usize,
    /// Their bytes
    pub bytes: u64,
}

/// Hard-links the files of a set into another directory, so a tool that uploads a whole
/// directory uploads only that set, from the same inodes and so the same page cache
pub fn link(args: &LinkArgs) -> Result<LinkReport> {
    let manifest = Manifest::load(&args.manifest)?;
    if args.out.exists() && std::fs::read_dir(&args.out)?.next().is_some() {
        bail!("{} is not empty", args.out.display());
    }
    let files = manifest.files_in(args.files);
    ensure!(
        !files.is_empty(),
        "the manifest has no {:?} files",
        args.files
    );
    let mut bytes = 0;
    for (path, file) in &files {
        let source = args.root.join(path);
        let size = std::fs::metadata(&source)
            .wrap_err_with(|| format!("reading {}", source.display()))?
            .len();
        ensure!(
            size == file.size,
            "{} holds {size} bytes, the manifest says {}",
            source.display(),
            file.size
        );
        let dest = args.out.join(path);
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)
                .wrap_err_with(|| format!("creating {}", parent.display()))?;
        }
        std::fs::hard_link(&source, &dest)
            .wrap_err_with(|| format!("linking {} to {}", dest.display(), source.display()))?;
        bytes += size;
    }
    Ok(LinkReport {
        files: args.files,
        count: files.len(),
        bytes,
    })
}

/// The CRC of `len` bytes made of `blocks` in order, each `block` bytes but the last
fn crc_of(blocks: &[BlockHash], len: u64, block: u64) -> (Crc64Nvme, Crc32c) {
    blocks.iter().enumerate().fold(
        (Crc64Nvme::of(&[]), Crc32c::of(&[])),
        |(nvme, crc), (index, hash)| {
            let size = (len - index as u64 * block).min(block);
            (
                nvme.combine(hash.crc, size),
                crc.combine(hash.castagnoli, size),
            )
        },
    )
}

/// Generates, writes and hashes one block of a file
fn write_block(
    spec: &FileSpec,
    path: &Path,
    index: u64,
    block: u64,
    split: u64,
    buf: &mut [u8],
) -> Result<BlockHash> {
    let offset = index * block;
    let len = (spec.size - offset).min(block) as usize;
    let bytes = &mut buf[..len];
    fill(bytes, splitmix(spec.seed ^ splitmix(index)));
    if spec.size > block {
        let file = OpenOptions::new()
            .write(true)
            .open(path)
            .wrap_err_with(|| format!("opening {}", path.display()))?;
        file.write_all_at(bytes, offset)
            .wrap_err_with(|| format!("writing {}", path.display()))?;
    } else {
        std::fs::write(path, &*bytes).wrap_err_with(|| format!("writing {}", path.display()))?;
    }
    let (object_offset, object_len) = if spec.size > split {
        let start = offset / split * split;
        (offset - start, split.min(spec.size - start))
    } else {
        (offset, spec.size)
    };
    let file_hash = block_hash(bytes, offset, spec.size);
    let object_hash = if object_offset == offset && object_len == spec.size {
        file_hash
    } else {
        block_hash(bytes, object_offset, object_len)
    };
    Ok(BlockHash {
        file: file_hash,
        object: object_hash,
        crc: Crc64Nvme::of(bytes),
        castagnoli: Crc32c::of(bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_release_layout() {
        let specs = release_mix(1, 1.0, SMALL_FILES);
        let large: Vec<_> = specs.iter().filter(|f| f.large).collect();
        assert_eq!((specs.len(), large.len()), (9213, 16));
        assert_eq!(large.iter().map(|f| f.size).sum::<u64>(), 165_403_177_371);
        assert_eq!(
            specs
                .iter()
                .map(|f| objects_of(&f.rel, f.size, 24 << 30).len())
                .sum::<usize>(),
            9217
        );
    }

    fn read_range(path: &Path, offset: u64, len: u64) -> Vec<u8> {
        let mut buf = vec![0u8; len as usize];
        File::open(path)
            .unwrap()
            .read_exact_at(&mut buf, offset)
            .unwrap();
        buf
    }

    /// The manifest must match an independent hash of the bytes on disk: whole-file BLAKE3 and
    /// CRC, each split object's own BLAKE3 and CRC, the large set must be the release's files
    /// over 64 MiB, and a second run must write the same bytes
    #[test]
    fn manifest_matches_the_bytes_on_disk() {
        use crate::download::{KeysArgs, keys};

        let dir = tempfile::tempdir().unwrap();
        let gen_args = |name: &str| GenArgs {
            root: dir.path().join(name),
            manifest: dir.path().join(format!("{name}.json")),
            seed: 7,
            // split files of about 6, 4 and 3.3 MB at 3 MiB parts, so 1 MiB blocks and
            // objects of several blocks
            scale: 1e-4,
            small_files: 40,
            split_bytes: ByteSize(3 << 20),
            threads: Some(4),
        };
        let args = gen_args("a");
        let manifest = generate(&args).unwrap();
        assert_eq!(manifest.files.len(), LARGE_FILES.len() + 40);
        assert!(manifest.total_bytes > 10 << 20);
        // at this scale every file is under 64 MiB, so the set comes from the release's names
        let large: Vec<&str> = manifest.files_in(FileSet::Large).into_keys().collect();
        let mut release: Vec<&str> = LARGE_FILES.iter().map(|(path, _)| *path).collect();
        release.sort_unstable();
        assert_eq!(large, release);
        let large_objects = manifest.objects_in(FileSet::Large).unwrap();
        // 13 whole large files and the 3 split files' 2 objects each
        assert_eq!(large_objects.len(), 13 + 3 * 2);
        assert!(
            large_objects
                .iter()
                .all(|o| release.contains(&o.file.as_str()))
        );
        assert_eq!(
            manifest.objects_in(FileSet::All).unwrap().len(),
            manifest.objects.len()
        );
        let files = manifest.files_in(FileSet::All);

        let mut by_file: BTreeMap<String, Vec<&ExpectedObject>> = BTreeMap::new();
        for object in &manifest.objects {
            let file = object
                .key
                .rsplit_once(".part-")
                .map_or(object.key.as_str(), |(file, _)| file);
            by_file.entry(file.to_string()).or_default().push(object);
        }
        assert_eq!(by_file.len(), manifest.files.len());
        let mut split_files = 0;
        for (file, objects) in &by_file {
            let path = args.root.join(file);
            let bytes = std::fs::read(&path).unwrap();
            let whole = blake3::hash(&bytes).to_hex().to_string();
            let expected = files[file.as_str()];
            assert_eq!(expected.size, bytes.len() as u64);
            assert_eq!(expected.crc32c, Some(Crc32c::of(&bytes)));
            assert_eq!(expected.crc64nvme, Crc64Nvme::of(&bytes).to_base64());
            assert!(objects.iter().all(|object| object.file == *file));
            if objects.len() > 1 {
                split_files += 1;
                let mut offset = 0;
                for (index, object) in objects.iter().enumerate() {
                    assert_eq!(object.key, format!("{file}.part-{index:04}"));
                    let part = read_range(&path, offset, object.size);
                    assert_eq!(object.blake3, blake3::hash(&part).to_hex().to_string());
                    assert_eq!(object.crc32c, Some(Crc32c::of(&part)));
                    assert_eq!(object.crc64nvme, Crc64Nvme::of(&part).to_base64());
                    assert_eq!(object.whole_blake3.as_deref(), Some(whole.as_str()));
                    assert_eq!(object.whole_parts, Some(objects.len() as u64));
                    offset += object.size;
                }
                assert_eq!(offset, bytes.len() as u64);
            } else {
                let object = objects[0];
                assert_eq!(object.size, bytes.len() as u64);
                assert_eq!(object.blake3, whole);
                assert_eq!(object.crc64nvme, Crc64Nvme::of(&bytes).to_base64());
                assert_eq!(object.whole_blake3, None);
            }
        }
        assert_eq!(split_files, 3);

        // gcloud must copy the exact object boundaries that the native uploader uses
        let stage = dir.path().join("stage");
        let staging = KeysArgs {
            manifest: args.manifest,
            materialize_from: Some(args.root),
            out: Some(stage.clone()),
            files: FileSet::All,
        };
        let list = keys(&staging).unwrap();
        assert_eq!(list.lines().count(), manifest.objects.len());
        for (key, object) in list.lines().zip(&manifest.objects) {
            assert_eq!(key, object.key);
            let bytes = std::fs::read(stage.join(key)).unwrap();
            assert_eq!(bytes.len() as u64, object.size);
            assert_eq!(blake3::hash(&bytes).to_hex().as_str(), object.blake3);
        }
        assert!(keys(&staging).is_err());

        // same seed, same bytes; the tree's bytes depend on nothing but the seed and names
        let again = generate(&gen_args("b")).unwrap();
        assert_eq!(again, manifest);
        let mut damaged = again;
        damaged.objects.remove(0);
        assert!(damaged.check_layout().is_err());
    }
}
