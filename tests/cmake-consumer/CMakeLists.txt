cmake_minimum_required(VERSION 3.14)

project(QAMQPCMakeConsumer LANGUAGES CXX)

if(NOT DEFINED QAMQP_EXPECT_VERSION OR QAMQP_EXPECT_VERSION STREQUAL "")
    message(FATAL_ERROR "Supply the independently expected QAMQP release version")
endif()
find_package(QAMQP ${QAMQP_EXPECT_VERSION} EXACT CONFIG REQUIRED)

add_executable(qamqp-consumer main.cpp)
target_link_libraries(qamqp-consumer PRIVATE QAMQP::qamqp)