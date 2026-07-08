CC := gcc
CFLAGS := -Wall -Wextra -Wpedantic -g
LDFLAGS := -pthread

SRCS := main.c GreenThread.c RunQueue.c VM.c Worker.c
OBJS := $(SRCS:.c=.o)
TARGET := mnscheduler

.PHONY: all clean run

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(OBJS) $(LDFLAGS) -o $(TARGET)

%.o: %.c
	$(CC) $(CFLAGS) -c $< -o $@

run: $(TARGET)
	./$(TARGET)

clean:
	rm -f $(OBJS) $(TARGET)
