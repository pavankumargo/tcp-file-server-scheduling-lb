CXX := g++
CXXFLAGS := -std=c++17 -pthread -O2 -Wall -Wextra -Wno-unused-parameter

# server and client are the Part A sources, byte-for-byte unchanged.
all: server client lb

server: src/server.cpp src/common.hpp src/json.hpp
	$(CXX) $(CXXFLAGS) -o $@ src/server.cpp

client: src/client.cpp src/common.hpp src/json.hpp
	$(CXX) $(CXXFLAGS) -o $@ src/client.cpp

lb: src/lb.cpp src/common.hpp src/json.hpp
	$(CXX) $(CXXFLAGS) -o $@ src/lb.cpp

clean:
	rm -f server client lb

.PHONY: all clean
