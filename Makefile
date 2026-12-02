CC ?= gcc
CFLAGS ?= -std=c99 -Wall -Wextra -O2
INCLUDES := -Iinclude -Ivendor/mongoose
LDLIBS := -lws2_32

LIB_OBJS := build/src/yamux.o build/src/yamux_frame.o build/src/yamux_mongoose.o
MONGOOSE_OBJ := build/vendor/mongoose/mongoose.o

.PHONY: all test clean

all: build/yamux_echo.exe build/yamux_client.exe build/yamux_ws_echo.exe build/yamux_ws_client.exe build/test_yamux.exe build/test_yamux_ws.exe

build/%.o: %.c
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) $(INCLUDES) -c $< -o $@

build/yamux_echo.exe: examples/echo.c $(LIB_OBJS) $(MONGOOSE_OBJ)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ $(LDLIBS)

build/yamux_client.exe: examples/client.c $(LIB_OBJS) $(MONGOOSE_OBJ)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ $(LDLIBS)

build/yamux_ws_echo.exe: examples/ws_echo.c $(LIB_OBJS) $(MONGOOSE_OBJ)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ $(LDLIBS)

build/yamux_ws_client.exe: examples/ws_client.c $(LIB_OBJS) $(MONGOOSE_OBJ)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ $(LDLIBS)

build/test_yamux.exe: tests/test_yamux.c $(LIB_OBJS) $(MONGOOSE_OBJ)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ $(LDLIBS)

build/test_yamux_ws.exe: tests/test_yamux_ws.c $(LIB_OBJS) $(MONGOOSE_OBJ)
	$(CC) $(CFLAGS) $(INCLUDES) $^ -o $@ $(LDLIBS)

test: build/test_yamux.exe build/test_yamux_ws.exe
	./build/test_yamux.exe
	./build/test_yamux_ws.exe

clean:
	rm -rf build
