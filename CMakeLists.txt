cmake_minimum_required(VERSION 3.20)
project(FoldQuarry VERSION 1.0.0 LANGUAGES CXX)

option(FOLDQUARRY_SANITIZE "Enable address and undefined behavior sanitizers" OFF)
set(CMAKE_CXX_EXTENSIONS OFF)
add_library(foldquarry
    column/schema.cpp column/batch.cpp column/text.cpp column/archive.cpp
    keys/key.cpp keys/project.cpp
    aggregate/plan.cpp aggregate/state.cpp aggregate/table.cpp
    spill/bytes.cpp spill/file.cpp spill/framing.cpp spill/run.cpp spill/partition.cpp spill/merge.cpp
    result/output.cpp result/catalogue.cpp result/export.cpp result/reconcile.cpp result/projection.cpp
    schedule/engine.cpp schedule/ingest.cpp schedule/merge_budget.cpp schedule/reduce.cpp
    schedule/audit.cpp schedule/command.cpp schedule/convert.cpp)
target_include_directories(foldquarry PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_features(foldquarry PUBLIC cxx_std_20)
target_compile_options(foldquarry PRIVATE -Wall -Wextra -Wconversion -Wsign-conversion -Wshadow)
if(FOLDQUARRY_SANITIZE)
    target_compile_options(foldquarry PUBLIC -fno-omit-frame-pointer -fsanitize=address,undefined
        -fno-pie)
    target_link_options(foldquarry PUBLIC -fsanitize=address,undefined -no-pie)
endif()
add_executable(fq schedule/main.cpp)
target_link_libraries(fq PRIVATE foldquarry)
include(CTest)
if(BUILD_TESTING)
    add_executable(fq-tests tests/tests.cpp)
    target_link_libraries(fq-tests PRIVATE foldquarry)
    foreach(suite column keys aggregate spill lifecycle oracle projection)
        add_test(NAME ${suite} COMMAND fq-tests ${suite})
    endforeach()
    add_test(NAME cli COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/tests/cli.sh" $<TARGET_FILE:fq>)
    add_test(NAME projection-cli COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/tests/projection.sh"
        $<TARGET_FILE:fq>)
endif()
add_executable(fq-benchmark bench/benchmark.cpp)
target_link_libraries(fq-benchmark PRIVATE foldquarry)
