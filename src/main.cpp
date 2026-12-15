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
  // Flush after every std::cout / std::cerr
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  /*
  for(int i=0; i<argc; i++)
  {
    std::cout << i << ": " << argv[i] << std::endl;
  }
  */

  if(argc >2)
  {
    if(std::string(argv[1]) == "--port")
    {
      port = std::stoull(argv[2]);
    }
  }
  RedisServer r_server(port);

  if(!r_server.launchServer())
    return 1;

  r_server.runEventLoop();

  return 0;
}
