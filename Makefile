CC = gcc
CFLAGS = -Wall -Wextra -O2 -g
TARGET = printer_queue
SRC = printer_queue.c

all: $(TARGET)

$(TARGET): $(SRC)
	$(CC) $(CFLAGS) -o $@ $<

run: $(TARGET)
	./$(TARGET)

clean:
	rm -f $(TARGET) *.o

.PHONY: all run clean
