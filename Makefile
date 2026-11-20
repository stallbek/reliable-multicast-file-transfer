JAVAC ?= javac
BUILD = build
SOURCES = $(wildcard src/*.java)

all: $(BUILD)/.compiled

$(BUILD)/.compiled: $(SOURCES) Makefile
	mkdir -p $(BUILD)
	$(JAVAC) --release 17 -d $(BUILD) $(SOURCES)
	touch $@

clean:
	rm -rf $(BUILD)

.PHONY: all clean
