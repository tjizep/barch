# Turns on NumKong's x86 kernels that the compiler can emit, whatever -march is.
#
# Each NumKong kernel carries its own `#pragma GCC target`, but it is only
# compiled when its NK_TARGET_<ISA> gate is on. Left alone, a gate follows the
# -march macros, so x86-64-v3 drops every AVX-512 kernel, even on a CPU that has
# AVX-512 (DONE 981 measured 2-3.5x slower bf16). The dispatcher checks the CPU
# at run time, so a kernel the CPU lacks is never called.
#
# NumKong's own portable build does the same: compile a probe per ISA, and turn
# the gate on when it compiles. The ISAs, flags and probe files are read from
# NumKong's nk_x86_isa_probes.cmake, so there is no second list to keep up to
# date. Only the gates that pass are set; the rest stay automatic.
#
# Used by CMakeLists.txt and win32/CMakeLists.txt - TODO 1034, TODO 1035.
include(CheckSourceCompiles)

function(barch_numkong_probes target source_dir)
    if (NOT CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
        return()
    endif ()
    set(_list "${source_dir}/cmake/nk_x86_isa_probes.cmake")
    if (NOT EXISTS "${_list}")
        message(WARNING "NumKong has no ${_list}; kernels follow -march only")
        return()
    endif ()
    file(READ "${_list}" _probes)
    string(REGEX MATCHALL "nk_isa_probe_\\(nk_target_[a-z0-9]+ \"[^\"]*\" \"[^\"]*\" \"[^\"]*\"\\)"
            _calls "${_probes}")
    set(_on "")
    foreach (_call IN LISTS _calls)
        string(REGEX REPLACE "^nk_isa_probe_\\(nk_target_([a-z0-9]+) \"[^\"]*\" \"([^\"]*)\" \"([^\"]*)\"\\)$"
                "\\1;\\2;\\3" _parts "${_call}")
        list(GET _parts 0 _isa)
        list(GET _parts 1 _flags)
        list(GET _parts 2 _probe)
        file(READ "${source_dir}/${_probe}" _src)
        # local to this function, so the caller's value is untouched
        set(CMAKE_REQUIRED_FLAGS "${_flags}")
        check_source_compiles(C "${_src}" barch_nk_${_isa}_compiles)
        if (barch_nk_${_isa}_compiles)
            string(TOUPPER "${_isa}" _ISA)
            target_compile_definitions(${target} PRIVATE NK_TARGET_${_ISA}=1)
            list(APPEND _on ${_isa})
        endif ()
    endforeach ()
    message("NumKong kernels built for: ${_on}")
endfunction()
