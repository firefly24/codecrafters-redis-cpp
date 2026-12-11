#pragma once

#include <string>
#include <vector>
#include "message_types.hpp"
#include "stream_store.hpp"

//class MsgType;

class RESPEncoder
{

 private:
  static std::string prefix;
  static std::string separator;
 public:
    
  RESPEncoder() = delete;
  static std::string encodeMsg(std::string msg, MsgType encode_type);
  static std::string encodeMsgArray(const std::vector<std::string>& array);
  static std::string encodeRawArray(const std::vector<std::string>& encoded_entries);
  static std::string encodeStreamEntry(const StreamEntry& entry);

  static std::string encodeStream(const std::vector<StreamEntry>& entries);
  static std::string encodeResponse(const CommandResult& response);

    // Delete copy 
    //RESPEncoder& operator=(const RESPEncoder&) = delete;
    //RESPEncoder(const RESPEncoder&) = delete;

    //Delete move
   // RESPEncoder& operator=(const RESPEncoder&&) = delete;
    //RESPEncoder(const RESPEncoder&&) = delete;
};





