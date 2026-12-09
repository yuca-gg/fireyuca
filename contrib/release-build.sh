#!/bin/sh
# release-build.sh <builddir> <machine> <tag>: the firedancer binary of a
# release, in build/<builddir> (.goreleaser.yaml runs it).
#
# Nothing of the build host goes into the binary.  The build info it
# embeds (fd_log_build_info, $(OBJDIR)/info) is written here with the
# tag where the $(OBJDIR)/info rule records the user, host, directory
# and git status, and make is told never to remake it (-o).  The
# checkout directory is mapped to "." (-ffile-prefix-map), so the debug
# info and any absolute source path name no directory of the host.  It
# is mapped as both its logical and its physical path: through a
# symlink, the compiler records the one $PWD names, and the other when
# $PWD is not set.
set -eu

if [ $# -ne 3 ]; then
  echo "usage: $0 <builddir> <machine> <tag>" >&2
  exit 2
fi

dir=build/$1
mkdir -p "$dir"
printf '# date     %s\n# source   %s\n# machine  %s\n# extras   \n' \
  "$(date +'%Y-%m-%d %H:%M:%S %z')" "$3" "$2" > "$dir/info"
exec ./contrib/make-j -o "$dir/info" firedancer BUILDDIR="$1" MACHINE="$2" \
  EXTRA_CPPFLAGS="-ffile-prefix-map=$(pwd -L)=. -ffile-prefix-map=$(pwd -P)=."
