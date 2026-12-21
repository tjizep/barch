#!/usr/bin/env bash
# Clang's thread-safety analysis over the files that use src/thread_safety.h -
# TODO 1148. It only parses: nothing is built or linked.
#
#   ci/thread_safety.sh <configured build dir>
#
# The build dir gives the defines and include paths of the barchd target. Any
# Makefiles tree works, configured for GCC or clang. A thread-safety
# warning fails the check; other warnings are left to the normal builds.
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
build=${1:?usage: ci/thread_safety.sh <configured build dir>}
cxx=${CLANGXX:-clang++}

flags=$build/CMakeFiles/barchd.dir/flags.make
if [ ! -f "$flags" ]; then
    echo "no $flags: configure $build with -G \"Unix Makefiles\"" >&2
    exit 2
fi
defines=$(sed -n 's/^CXX_DEFINES = //p' "$flags")
includes=$(sed -n 's/^CXX_INCLUDES = //p' "$flags")

# clang picks the newest GCC it finds; take the one whose libstdc++ is installed
gcc_dir=""
for d in $(ls -d /usr/lib/gcc/x86_64-linux-gnu/* 2>/dev/null | sort -V -r); do
    if [ -d "/usr/include/c++/$(basename "$d")" ]; then gcc_dir=$d; break; fi
done

# the .cpp files that include the header, directly or through other headers
users=$(grep -rlE '#include "([a-z_./]*/)?thread_safety\.h"' "$here/src" || true)
while :; do
    names=$(for f in $users; do case $f in *.h|*.hpp) basename "$f";; esac; done | sort -u)
    [ -z "$names" ] && break
    pattern=$(echo "$names" | sed 's/\./\\./g' | paste -sd'|')
    more=$(grep -rlE "#include \"([a-z_./]*/)?($pattern)\"" "$here/src" || true)
    next=$(printf '%s\n%s\n' "$users" "$more" | sort -u)
    [ "$next" = "$(printf '%s\n' "$users" | sort -u)" ] && break
    users=$next
done
files=$(printf '%s\n' "$users" | grep '\.cpp$' | sort -u)

# one file: its name, then anything clang says, all at once so jobs don't mix
check() {
    local f=$1 out rc=0
    # shellcheck disable=SC2086
    out=$("$cxx" ${gcc_dir:+--gcc-install-dir=$gcc_dir} -std=c++20 -fsyntax-only \
            $defines $includes -Wno-everything -Wthread-safety -Wthread-safety-beta \
            -Werror=thread-safety -Werror=thread-safety-beta "$f" 2>&1) || rc=1
    printf '== %s\n%s' "${f#$here/}" "${out:+$out$'\n'}"
    return $rc
}
export -f check
export cxx gcc_dir defines includes here
jobs=${JOBS:-$(nproc)}
# xargs exits 123 when any check failed
printf '%s\n' $files | xargs -P "$jobs" -I{} bash -c 'check "$1"' _ {}
