cmake_minimum_required(VERSION 3.16)
project(yamux_mongoose C)

set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)

add_library(mongoose STATIC vendor/mongoose/mongoose.c)
target_include_directories(mongoose PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/vendor/mongoose)
if(WIN32)
  target_link_libraries(mongoose PUBLIC ws2_32)
endif()

add_library(yamux STATIC
  src/yamux.c
  src/yamux_frame.c
  src/yamux_mongoose.c)
target_include_directories(yamux PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(yamux PUBLIC mongoose)

add_executable(yamux_echo examples/echo.c)
target_link_libraries(yamux_echo PRIVATE yamux)

add_executable(yamux_client examples/client.c)
target_link_libraries(yamux_client PRIVATE yamux)

add_executable(yamux_ws_echo examples/ws_echo.c)
target_link_libraries(yamux_ws_echo PRIVATE yamux)

add_executable(yamux_ws_client examples/ws_client.c)
target_link_libraries(yamux_ws_client PRIVATE yamux)

enable_testing()
add_executable(test_yamux tests/test_yamux.c)
target_link_libraries(test_yamux PRIVATE yamux)
add_test(NAME yamux COMMAND test_yamux)

add_executable(test_yamux_ws tests/test_yamux_ws.c)
target_link_libraries(test_yamux_ws PRIVATE yamux)
add_test(NAME yamux_ws COMMAND test_yamux_ws)
