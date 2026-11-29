set(BASE "${CMAKE_CURRENT_SOURCE_DIR}")

set(
    SOURCES
    "${BASE}/build.cpp"
    "${BASE}/entwine.cpp"
    "${BASE}/info.cpp"
    "${BASE}/merge.cpp"
    # "${BASE}/scan.cpp"
)

if (WIN32)
    if (WINDOWS_ALLOCATOR STREQUAL "mimalloc")
        # use mimalloc, but fallback to segment heap if not found
        find_package(mimalloc CONFIG)
        if (mimalloc_FOUND)
            message(STATUS "using mimalloc ${mimalloc_VERSION} to build entwine.exe")
            # avoid linking Debug mimalloc in RelWithDebInfo builds
            set_target_properties(mimalloc PROPERTIES
                MAP_IMPORTED_CONFIG_RELWITHDEBINFO "RelWithDebInfo;Release"
                MAP_IMPORTED_CONFIG_MINSIZEREL "MinSizeRel;Release")
            # make sure mimalloc.dll is imported first and use /INCLUDE to keep it
            set(ALLOCATOR_LIBS mimalloc)
            set(ALLOCATOR_LINK_OPTIONS /INCLUDE:mi_version)
            install(
                FILES
                    $<TARGET_FILE:mimalloc>
                    $<TARGET_FILE_DIR:mimalloc>/mimalloc-redirect.dll
                DESTINATION bin)
        else()
            # fallback to SegmentHeap
            message(STATUS
                "mimalloc not found; using segment heap instead")
            set(WINDOWS_ALLOCATOR "SegmentHeap")
        endif()
    endif()
    if (WINDOWS_ALLOCATOR STREQUAL "SegmentHeap")
        # enable segment heap by using manifest XML file
        list(APPEND SOURCES "${BASE}/app.manifest")
    endif()
endif()

set(CMAKE_THREAD_PREFER_PTHREAD TRUE)
find_package(Threads REQUIRED)

add_executable(app ${SOURCES})
compiler_options(app)
add_dependencies(app entwine)
target_link_options(app PRIVATE ${ALLOCATOR_LINK_OPTIONS})

target_link_libraries(app
    PRIVATE
        ${ALLOCATOR_LIBS}
        entwine
        ${PDAL_LIBRARIES}
        ${CMAKE_DL_LIBS}
        ${CMAKE_THREAD_LIBS_INIT}
        pdalcpp
        OpenSSL::applink
        OpenSSL::Crypto
)
if (CURL_FOUND)
    target_link_libraries(app
        PRIVATE
            CURL::libcurl
    )
endif()



if (DEFINED BACKTRACE_DEFS)
  target_link_libraries(app PRIVATE ${Backtrace_LIBRARIES})
endif (DEFINED BACKTRACE_DEFS)

set_target_properties(app PROPERTIES OUTPUT_NAME entwine)

install(TARGETS app DESTINATION bin)
