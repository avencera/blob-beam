#!/usr/bin/env bash
# The submitter's last step after a benchmark job, however it ended (bench/README.md, "Running
# on AWS"): copies the job's results out of the run, aborts every multipart upload left open
# under it, deletes every object under it, and exits non-zero unless the run then holds no
# object and no open multipart upload. Run it with credentials that can list and abort
# multipart uploads in the bucket, not the run's own: those cannot list multipart uploads.
#
#   bench/sweep-run.sh <bucket> <run prefix, such as staging/blob-beam-bench-1/> <results dir>
#
# Environment: anything the AWS CLI reads (AWS_PROFILE, AWS_ENDPOINT_URL for a dry run)
# shellcheck disable=SC2016 # the backticks are JMESPath literals, not shell
set -euo pipefail

bucket=${1:?usage: sweep-run.sh <bucket> <run prefix> <results dir>}
prefix=${2:?usage: sweep-run.sh <bucket> <run prefix> <results dir>}
out=${3:?usage: sweep-run.sh <bucket> <run prefix> <results dir>}
# a run lives two segments down; anything shorter would sweep other runs too
if [[ ! $prefix =~ ^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+/$ ]]; then
	echo "sweep: the prefix must be <dir>/<run>/, not $prefix" >&2
	exit 2
fi

mkdir -p "$out"
if aws s3 cp --recursive --only-show-errors "s3://$bucket/${prefix}results/" "$out/"; then
	echo "sweep: results in $out: $(find "$out" -type f | wc -l) files"
else
	echo "sweep: copying ${prefix}results/ failed; sweeping anyway" >&2
fi

aws s3api list-multipart-uploads --bucket "$bucket" --prefix "$prefix" \
	--query 'Uploads[].[Key,UploadId]' --output text |
	while read -r key id; do
		if [[ -n $key && $key != None ]]; then
			aws s3api abort-multipart-upload --bucket "$bucket" --key "$key" --upload-id "$id"
			echo "sweep: aborted the upload of $key"
		fi
	done
aws s3 rm --recursive --only-show-errors "s3://$bucket/$prefix"

# counted from the listing, as some stores leave KeyCount out of an empty one
objects=$(aws s3api list-objects-v2 --bucket "$bucket" --prefix "$prefix" \
	--query 'length(Contents || `[]`)' --output text)
uploads=$(aws s3api list-multipart-uploads --bucket "$bucket" --prefix "$prefix" \
	--query 'length(Uploads || `[]`)' --output text)
echo "sweep: $objects objects and $uploads open multipart uploads left under s3://$bucket/$prefix"
[[ $objects == 0 && $uploads == 0 ]]
