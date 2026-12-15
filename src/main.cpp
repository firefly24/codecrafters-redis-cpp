#include <cstdint>
#include <iostream>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>

#include "redis_server.hpp"

int main(int argc, char **argv) {

  uint64_t port=0;
  bool replica = false;
  // Flush after every std::cout / std::cerr
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  if(argc >2)
  {
    if(std::string(argv[1]) == "--port")
    {
      port = std::stoull(argv[2]);
    }
  }

  if(argc > 4)
  {
    if(std::string(argv[3]) == "--replicaof")
    {
      replica = true;
    }
  }


  RedisServer r_server(port,replica);

  if(!r_server.launchServer())
    return 1;

  r_server.runEventLoop();

  return 0;
}
