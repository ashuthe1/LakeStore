#pragma once
#include "../iterator.h"
#include <queue>
#include <vector>

namespace lakestore {

// Merges children (encoded internal keys) into one sorted stream. Takes
// ownership of them. An error in any child ends the iteration, because going
// on without it could surface stale versions of its keys.
class MergingIterator : public Iterator {
public:
    explicit MergingIterator(const std::vector<Iterator*>& children)
        : children_(children) {}

    ~MergingIterator() override {
        for (auto* child : children_) delete child;
    }

    MergingIterator(const MergingIterator&) = delete;
    MergingIterator& operator=(const MergingIterator&) = delete;

    bool Valid() const override { return current_ != nullptr; }

    void SeekToFirst() override {
        Reset();
        for (auto* child : children_) {
            child->SeekToFirst();
            if (!Push(child)) return;
        }
        PopSmallest();
    }

    void Seek(const Slice& target) override {
        Reset();
        for (auto* child : children_) {
            child->Seek(target);
            if (!Push(child)) return;
        }
        PopSmallest();
    }

    void Next() override {
        if (current_ == nullptr) return;
        current_->Next();
        if (!Push(current_)) return;
        PopSmallest();
    }

    Slice key() const override { return current_->key(); }
    Slice value() const override { return current_->value(); }
    Status status() const override { return status_; }

private:
    struct Greater {
        bool operator()(const Iterator* a, const Iterator* b) const {
            return CompareEncodedInternalKeys(a->key(), b->key()) > 0;
        }
    };

    void Reset() {
        heap_ = {};
        current_ = nullptr;
        status_ = Status::OK();
    }

    bool Push(Iterator* child) {
        if (child->Valid()) {
            heap_.push(child);
            return true;
        }
        Status s = child->status();
        if (s.ok()) return true;
        Reset();
        status_ = s;
        return false;
    }

    void PopSmallest() {
        if (heap_.empty()) {
            current_ = nullptr;
            return;
        }
        current_ = heap_.top();
        heap_.pop();
    }

    std::vector<Iterator*> children_;
    std::priority_queue<Iterator*, std::vector<Iterator*>, Greater> heap_;
    Iterator* current_ = nullptr;
    Status status_;
};

} // namespace lakestore
