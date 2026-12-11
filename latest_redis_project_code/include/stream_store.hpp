#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>
#include <utility>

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

    bool operator>(const EntryId& other) const
    {
        if(milliseconds == other.milliseconds)
            return sequence > other.sequence;
        
        return milliseconds > other.milliseconds;
    }

    std::string toString() const 
    {
        return std::to_string(milliseconds) + "-" + std::to_string(sequence);
    }

    bool isValid() const
    {
        return ( milliseconds != 0) || (sequence != 0);
    }

    bool isZero() const
    {
        return ( milliseconds == 0) && (sequence == 0);
    }

    static EntryId rangeStart(const std::string& raw_id);
    static EntryId rangeEnd(const std::string& raw_id);
};


static const EntryId zero_id_(0,0);

struct StreamEntry{
    EntryId entry_id;
    std::vector<std::pair<std::string,std::string>> kvalues;
};

class Stream{

private:
    std::vector<StreamEntry> stream_;

public:

    EntryId parseEntryId(const std::string& entryid_raw);
    EntryId getLastEntryId() const;
    StreamErr validateEntryId(const EntryId& new_entryid) const;

    StreamErr addEntry(std::string& entry_id,const std::vector<std::string>& kv_pairs);

    std::vector<StreamEntry> getEntriesRange(const std::string& start_id,const std::string& end_id);
    std::vector<StreamEntry> getEntriesAfter(const std::string& start_id);

    bool empty() const;
    std::size_t size() const;
};
