#pragma once

#include "../iterator.h"
#include "../types.h"
#include <memory>
#include <vector>

namespace lakestore {

// The user's view of a merged internal iterator at a fixed snapshot: the
// newest visible version of each key, with tombstones skipped. `pins` keeps
// the memtables and the version (and so its files) alive.
class DBIter : public Iterator {
public:
    DBIter(Iterator* internal_iter, SequenceNumber snapshot,
           std::vector<std::shared_ptr<const void>> pins)
        : pins_(std::move(pins)), iter_(internal_iter), snapshot_(snapshot) {}

    bool Valid() const override { return valid_; }

    void SeekToFirst() override {
        has_last_ = false;
        iter_->SeekToFirst();
        FindNextUserEntry();
    }

    void Seek(const Slice& target) override {
        has_last_ = false;
        InternalKey ik;
        ik.user_key = target.ToString();
        ik.seq = snapshot_;
        ik.type = kTypeValue;
        std::string encoded = ik.Encode();
        iter_->Seek(Slice(encoded));
        FindNextUserEntry();
    }

    void Next() override {
        if (!valid_) return;
        iter_->Next();
        FindNextUserEntry();
    }

    Slice key() const override { return Slice(user_key_); }
    Slice value() const override { return Slice(value_); }
    Status status() const override { return iter_->status(); }

private:
    void FindNextUserEntry() {
        valid_ = false;
        for (; iter_->Valid(); iter_->Next()) {
            Slice internal = iter_->key();
            Slice user_key = ExtractUserKey(internal);
            uint64_t tag = ExtractTag(internal);

            if ((tag >> 8) > snapshot_) continue;
            if (has_last_ && user_key == Slice(user_key_)) continue;

            has_last_ = true;
            user_key_.assign(user_key.data, user_key.size);
            if (static_cast<ValueType>(tag & 0xff) == kTypeDeletion) continue;

            Slice v = iter_->value();
            value_.assign(v.data, v.size);
            valid_ = true;
            return;
        }
    }

    std::vector<std::shared_ptr<const void>> pins_;
    std::unique_ptr<Iterator> iter_;
    SequenceNumber snapshot_;

    bool valid_ = false;
    bool has_last_ = false;
    std::string user_key_;
    std::string value_;
};

} // namespace lakestore
