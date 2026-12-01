//! Keeps the CLI's dependencies out of library-only builds of blob-beam

use std::process::Command;

use eyre::{Result, WrapErr, bail};

/// Crates only the `cli` feature may pull in
const CLI_ONLY: &[&str] = &["clap", "color-eyre"];

#[derive(clap::Args)]
pub struct Args {
    /// Pass `--locked` to `cargo tree`, as CI does
    #[arg(long)]
    locked: bool,
}

pub fn run(args: &Args) -> Result<()> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let mut command = Command::new(cargo);
    command.args([
        "tree",
        "--package",
        "blob-beam",
        "--no-default-features",
        "--edges",
        "normal,build",
        "--prefix",
        "none",
    ]);
    if args.locked {
        command.arg("--locked");
    }
    let output = command.output().wrap_err("running cargo tree")?;
    if !output.status.success() {
        bail!(
            "cargo tree failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let tree = String::from_utf8(output.stdout).wrap_err("cargo tree printed non-UTF-8")?;
    let found = cli_only_crates(&tree);
    if !found.is_empty() {
        bail!(
            "CLI dependencies in a --no-default-features build of blob-beam: {}",
            found.join(", ")
        );
    }
    eprintln!("check-lib-deps: no CLI dependencies in the library-only build");
    Ok(())
}

/// The `cargo tree --prefix none` lines naming a CLI-only crate
fn cli_only_crates(tree: &str) -> Vec<&str> {
    tree.lines()
        .filter(|line| {
            line.split_once(' ')
                .is_some_and(|(name, _)| CLI_ONLY.contains(&name))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::cli_only_crates;

    #[test]
    fn finds_cli_crates_by_exact_name() {
        let tree = "blob-beam v0.1.0 (/repo)\nclap_builder v4.5.0\nclap v4.5.0\ncolor-eyre v0.6.5\neyre v0.6.12\n";
        assert_eq!(
            cli_only_crates(tree),
            vec!["clap v4.5.0", "color-eyre v0.6.5"]
        );
        assert!(cli_only_crates("eyre v0.6.12\nclap_lex v0.7.0\n").is_empty());
    }
}
