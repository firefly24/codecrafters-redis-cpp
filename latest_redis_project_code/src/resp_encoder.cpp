#include <stdexcept>
#include <string>
#include "resp_encoder.hpp"
#include "message_types.hpp"
#include "stream_store.hpp"
#include <stdexcept>
#include <vector>

std::string RESPEncoder::separator = "\r\n";
std::string RESPEncoder::prefix = "+";

std::string RESPEncoder::encodeMsg(std::string msg, MsgType encode_type)
{
    if(encode_type == MsgType::SIMPLE)
    {
        return "+" + msg + separator;
    }
    if(encode_type == MsgType::BULK)
    {
        return "$" + std::to_string(msg.length()) + separator + msg + separator;
    }
    if(encode_type == MsgType::EMPTY)
    {
        return "$-1" + separator;
    }
    if(encode_type == MsgType::INTEGER)
    {
        return ":" + msg + separator;
    }
    if(encode_type == MsgType::INVALID)
        return "";
    if(encode_type == MsgType::NULL_ARRAY)
    {
        return "*-1" + separator;
    }
    if(encode_type == MsgType::ERROR)
    {
        return "-" + msg + separator;
    }
    if(encode_type == MsgType::DEFER)
    {
        throw std::runtime_error("DEFER should never be encoded");
    }
    if(encode_type == MsgType::RAW)
    {
        throw std::runtime_error("RAW msg should never be encoded");
    }
    return "";
}

std::string RESPEncoder::encodeResponse(const CommandResult& response)
{
    if(response.type == MsgType::ARRAY)
    {
        return RESPEncoder::encodeMsgArray(response.result_array);
    }
    if(response.type == MsgType::RAW)
    {
        return response.result;
    }
    else 
    {
        return RESPEncoder::encodeMsg(response.result, response.type);
    }
}

std::string RESPEncoder::encodeMsgArray(const std::vector<std::string>& array)
{
    std::string response = "*" + std::to_string(array.size()) + separator;
    
    for(const auto& word: array)
    {
        response += "$" + std::to_string(word.size()) + separator + word + separator;
    }
    return response;
}

std::string RESPEncoder::encodeRawArray(const std::vector<std::string>& encoded_entries)
{
    std::string response = "*" + std::to_string(encoded_entries.size()) + separator;

    for(const auto& element: encoded_entries)
    {
        response += element;
    }
    return response;
}

std::string RESPEncoder::encodeStreamEntry(const StreamEntry& entry)
{
    std::string encoded_entry = "*2" + separator + encodeMsg(entry.entry_id.toString(), MsgType::BULK);
    
    std::vector<std::string> elements;

    for(const auto& [key,value]: entry.kvalues)
    {   
        elements.push_back(key);
        elements.push_back(value);
    }
    
    encoded_entry += encodeMsgArray(elements);

    return encoded_entry;
}

std::string RESPEncoder::encodeStream(const std::vector<StreamEntry>& entries)
{
    std::vector<std::string> encoded_entries;
    encoded_entries.reserve(entries.size());

    for(const auto& entry: entries)
    {
        encoded_entries.push_back(encodeStreamEntry(entry));
    }
    return encodeRawArray(encoded_entries);
}
