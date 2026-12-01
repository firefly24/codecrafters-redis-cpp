#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>
#include <utility>
#include <unordered_map>

enum class StreamErr{
    NONE,
    ENTRY_ID_ZERO,
    ENTRY_ID_LESSER,
    INVALID_ARGS,
};
/*
const std::unordered_map<StreamErr,std::string> _stream_err_msg =
{
    {StreamErr::NONE, ""},
    {StreamErr::ENTRY_ID_ZERO,"ERR The ID specified in XADD must be greater than 0-0"},
    {StreamErr::ENTRY_ID_LESSER,"ERR The ID specified in XADD is equal or smaller than the target stream top item"}
};
*/

struct EntryId{
    uint64_t milliseconds;
    uint64_t sequence;

    EntryId(): milliseconds(0), sequence(0) {}

    EntryId(uint64_t timestamp_ms, uint64_t seqno): 
            milliseconds(timestamp_ms),
            sequence((seqno)) {}

    /*
    EntryId(const std::string& entryid_str)
    {
        std::size_t pos = entryid_str.find('-');
        
        if(pos == std::string::npos)
        {
            // TODO auto generate entryid
        }
        else
        {
            milliseconds = std::stoi(entryid_str.substr(0,pos));
            std::string seqno = entryid_str.substr(pos);
            if(seqno == "*")
            {
                // TODO: auto generate seqno
            }
            else 
            {
                sequence = std::stoi(seqno);
            }
        }
    }
        */

    bool operator>(const EntryId& other) const
    {
        if(milliseconds == other.milliseconds)
            return sequence > other.sequence;
        
        return milliseconds > other.milliseconds;
    }

    bool isValid() const
    {
        return ( milliseconds != 0) || (sequence != 0);
    }
};

struct StreamEntry{
    //std::string entry_id;
    EntryId entry_id;
    std::vector<std::pair<std::string,std::string>> kvalues;
};
using Stream = std::vector<StreamEntry>;

class StreamStore{

private:
    std::unordered_map<std::string,Stream> streams_store;


public:

    EntryId parseEntryId(const std::string& entryid_raw);
    StreamErr validateEntryId(const EntryId& new_entryid,const Stream& stream_name) const;

    StreamErr addEntry(const std::string& stream_name,const std::string& entry_id,const std::vector<std::string>& kv_pairs);

};
