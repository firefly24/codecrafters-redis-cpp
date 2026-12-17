#include <cstddef>
#include <cstdint>
#include <iostream>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unistd.h>
//#include <sys/types.h>
//#include <sys/socket.h>
//#include <arpa/inet.h>
//#include <netdb.h>

#include "redis_server.hpp"

int main(int argc, char **argv) {

  uint64_t port=0;
  bool replica = false;
  std::string master_host = "";
  uint64_t master_port = 0;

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

  if(argc >= 5)
  {
    if(std::string(argv[3]) == "--replicaof")
    {
      std::string master_address = argv[4];
      std::size_t pos = master_address.find(' ');
      if(pos == std::string::npos)
        return 1;
      
      master_host = master_address.substr(0,pos);
      std::string host_port = master_address.substr(pos+1);
      master_port = std::stoull(host_port);

      //std::cout << master_host << "  " << host_port <<std::endl;
      replica = true;
    }
  }


  RedisServer r_server(port,replica,master_host,master_port);

  if(!r_server.launchServer())
    return 1;

  r_server.runEventLoop();

  return 0;
}
