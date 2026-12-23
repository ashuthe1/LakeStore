package server

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"

	lakestore "github.com/ashuthe1/LakeStore"
)

const engineSrc = "storage-engine/src/"

// codeRef points at a function in the source: the text its first line contains,
// and the text of the lines worth looking at.
type codeRef struct {
	name, file, decl string
	marks            []string
}

// codeRefs are the functions a request runs through, by the names the
// inspector's stories use for them.
var codeRefs = map[string]codeRef{
	"op":              {"Node.handleDebugOp", "server/debug.go", "func (n *Node) handleDebugOp(", []string{"n.proposeTraced(cmd, trace)", "n.readBarrier(r.Context())", "n.fsm.Get(key)"}},
	"propose":         {"Node.proposeTraced", "server/server.go", "func (n *Node) proposeTraced(", []string{"case n.proposeCh <- p:", "case err := <-p.resp:"}},
	"proposer":        {"Node.proposer", "server/server.go", "func (n *Node) proposer(", []string{"n.submit(batch, EncodeCommands(cmds))"}},
	"submit":          {"Node.submit", "server/server.go", "func (n *Node) submit(", []string{"n.rf.Start(data)"}},
	"start":           {"Raft.Start", "raft/raft.go", "func (rf *Raft) Start(", []string{"rf.appendLocal(command)"}},
	"appendLocal":     {"Raft.appendLocal", "raft/raft.go", "func (rf *Raft) appendLocal(", []string{"rf.persistAppend([]Entry{entry})"}},
	"appendLog":       {"FileStorage.AppendLog", "raft/storage.go", "func (fs *FileStorage) AppendLog(", []string{"fs.logFile.Write(data)", "fsyncFile(fs.logFile)"}},
	"sendEntries":     {"Raft.sendEntries", "raft/raft.go", "func (rf *Raft) sendEntries(", []string{"rf.transport.AppendEntries(peer, args)", "p.match = match"}},
	"handleAppend":    {"Raft.HandleAppendEntries", "raft/raft.go", "func (rf *Raft) HandleAppendEntries(", []string{"prevTerm != args.PrevLogTerm", "rf.persistAppend(fresh)"}},
	"followerCommit":  {"Raft.HandleAppendEntries", "raft/raft.go", "func (rf *Raft) HandleAppendEntries(", []string{"rf.commitIndex = commit"}},
	"advanceCommit":   {"Raft.maybeAdvanceCommit", "raft/raft.go", "func (rf *Raft) maybeAdvanceCommit(", []string{"rf.majority(", "rf.commitIndex = index"}},
	"majority":        {"Raft.majority", "raft/raft.go", "func (rf *Raft) majority(", []string{"values[len(values)/2]"}},
	"applier":         {"Raft.applier", "raft/raft.go", "func (rf *Raft) applier(", []string{"ok = rf.deliver(ApplyMsg{"}},
	"applyLoop":       {"Node.applyLoop", "server/server.go", "func (n *Node) applyLoop(", []string{"n.fsm.Apply(msg.CommandIndex, msg.Command)"}},
	"fsmApply":        {"FSM.Apply", "server/fsm.go", "func (f *FSM) Apply(", []string{"putApplied(batch, index)", "f.db.Write(batch, false)"}},
	"dbWrite":         {"DBImpl::Write", engineSrc + "db/db_impl.cc", "Status DBImpl::Write(", []string{"wal->AppendRecord(Slice(record))", "DecodeAndInsert(mem.get()"}},
	"walAppend":       {"WAL::AppendRecord", engineSrc + "wal/wal.cc", "Status WAL::AppendRecord(", []string{"PutFixed32(&buffer, ComputeCRC(", "WriteFully(fd_"}},
	"memAdd":          {"MemTable::Add", engineSrc + "memtable/memtable.cc", "void MemTable::Add(", []string{"table_.Insert(ik, value.ToString())"}},
	"skipInsert":      {"SkipList::Insert", engineSrc + "memtable/skiplist.h", "void Insert(const InternalKey& key", []string{"update[i] = current;", "update[i]->SetNext(i, x);"}},
	"notify":          {"Node.notifyWaiters", "server/server.go", "func (n *Node) notifyWaiters(", []string{"p.resp <- err"}},
	"readBarrier":     {"Node.readBarrier", "server/server.go", "func (n *Node) readBarrier(", []string{"n.rf.ReadIndex(ctx)", "n.fsm.WaitApplied(ctx, index)"}},
	"readIndex":       {"Raft.ReadIndex", "raft/raft.go", "func (rf *Raft) ReadIndex(", []string{"rf.readSeq++", "rf.wakeReplicators()", "case <-req.done:"}},
	"completeReads":   {"Raft.completeReads", "raft/raft.go", "func (rf *Raft) completeReads(", []string{"rf.majority(rf.readSeq", "rf.reads[n].index = rf.commitIndex"}},
	"fsmGet":          {"FSM.Get", "server/fsm.go", "func (f *FSM) Get(", []string{"f.db.Get(key)"}},
	"dbGet":           {"DBImpl::Get", engineSrc + "db/db_impl.cc", "Status DBImpl::Get(", []string{"view.mem->Get(lkey", "view.imm->Get(lkey"}},
	"dbGetL0":         {"DBImpl::Get", engineSrc + "db/db_impl.cc", "Status DBImpl::Get(", []string{"key.compare(Slice(it->smallest.user_key)) < 0", "key.compare(Slice(it->largest.user_key)) > 0"}},
	"memGet":          {"MemTable::Get", engineSrc + "memtable/memtable.cc", "bool MemTable::Get(", []string{"iter->Seek(key.internal_key())", "found_key.type == kTypeDeletion"}},
	"skipSeek":        {"SkipList::Iterator::Seek", engineSrc + "memtable/skiplist.h", "void Seek(const InternalKey& target)", []string{"current = next;", "level--;"}},
	"findFile":        {"Version::FindFileInLevel", engineSrc + "db/manifest.cc", "const FileMetaData* Version::FindFileInLevel(", []string{"std::lower_bound(", "return nullptr;"}},
	"tableGet":        {"SSTableReader::Get", engineSrc + "sstable/sstable_reader.cc", "Status SSTableReader::Get(", []string{"MayContain(user_key)", "iiter->Seek(internal_key)", "GetBlock(opts, block_offset", "diter->Seek(internal_key)"}},
	"bloom":           {"BloomFilter::MayContain", engineSrc + "sstable/bloom_filter.cc", "bool BloomFilter::MayContain(", []string{"filter.data[bit_pos / 8] &", "return false; // Definitely"}},
	"blockSeek":       {"Block::Iterator::Seek", engineSrc + "sstable/block.cc", "void Block::Iterator::Seek(", []string{"CompareEncodedInternalKeys(mid_key, target) < 0", "Valid() && CompareEncodedInternalKeys(key(), target) < 0"}},
	"getBlock":        {"SSTableReader::GetBlock", engineSrc + "sstable/sstable_reader.cc", "Status SSTableReader::GetBlock(", []string{"block_cache->Lookup(", "ReadBlock(offset, size, &raw_block)", "block_cache->Insert("}},
	"rotate":          {"DBImpl::RotateMemTable", engineSrc + "db/db_impl.cc", "Status DBImpl::RotateMemTable(", []string{"imm_ = std::move(mem_);", "mem_ = std::make_shared<MemTable>();", "wal_ = std::move(new_wal);"}},
	"flush":           {"DBImpl::CompactMemTable", engineSrc + "db/db_impl.cc", "Status DBImpl::CompactMemTable(", []string{"WriteLevel0Table(imm.get(), number, &edit)", "InstallVersion(&edit)"}},
	"writeL0":         {"DBImpl::WriteLevel0Table", engineSrc + "db/db_impl.cc", "Status DBImpl::WriteLevel0Table(", []string{"writer.Add(iter->key(), iter->value());", "writer.Finish()"}},
	"tableFinish":     {"SSTableWriter::Finish", engineSrc + "sstable/sstable_writer.cc", "Status SSTableWriter::Finish(", []string{"WriteBlock(filter_block_.Finish())", "WriteBlock(index_block_.Finish())", "::fsync(fd_)"}},
	"logAndApply":     {"Manifest::LogAndApply", engineSrc + "db/manifest.cc", "Status Manifest::LogAndApply(", []string{"manifest_log_->AppendRecord(Slice(record))", "*current = std::move(next);"}},
	"removeObsolete":  {"DBImpl::RemoveObsoleteFiles", engineSrc + "db/db_impl.cc", "void DBImpl::RemoveObsoleteFiles(", []string{"num < manifest_->LogNumber()", "live.count(num) == 0"}},
	"majorCompaction": {"DBImpl::DoMajorCompaction", engineSrc + "db/db_impl.cc", "Status DBImpl::DoMajorCompaction(", []string{"compaction.PickInputs(", "MergeInputs(lock, &compaction"}},
	"pickInputs":      {"Compaction::PickInputs", engineSrc + "db/compaction.cc", "bool Compaction::PickInputs(", []string{"inputs_[0] = level_files;", "GetOverlappingInputs(level_ + 1"}},
	"mergeInputs":     {"DBImpl::MergeInputs", engineSrc + "db/db_impl.cc", "Status DBImpl::MergeInputs(", []string{"c->ShouldDrop(", "out->Add(merged.key(), merged.value());"}},
	"shouldDrop":      {"Compaction::ShouldDrop", engineSrc + "db/compaction.cc", "bool Compaction::ShouldDrop(", []string{"current_user_key_ == ikey.user_key", "return true; // Drop it", "return true; // Safe to drop"}},
}

type codeSnippet struct {
	Name  string `json:"name"`
	File  string `json:"file"`
	Line  int    `json:"line"`
	Code  string `json:"code"`
	Marks []int  `json:"marks"` // line numbers in the file
}

// find cuts the function out of the embedded source. It ends at the first
// closing brace that is indented like its first line.
func (r codeRef) find() (codeSnippet, error) {
	data, err := lakestore.Source.ReadFile(r.file)
	if err != nil {
		return codeSnippet{}, err
	}
	lines := strings.Split(string(data), "\n")
	start, end := -1, -1
	for i, line := range lines {
		if start < 0 && strings.Contains(line, r.decl) && !strings.HasSuffix(strings.TrimSpace(line), ";") {
			start = i
		} else if start >= 0 {
			indent := lines[start][:len(lines[start])-len(strings.TrimLeft(lines[start], " \t"))]
			if strings.HasPrefix(line, indent+"}") {
				end = i
				break
			}
		}
	}
	if end < 0 {
		return codeSnippet{}, fmt.Errorf("%s: no function with %q", r.file, r.decl)
	}

	s := codeSnippet{Name: r.name, File: r.file, Line: start + 1, Code: strings.Join(lines[start:end+1], "\n")}
	for _, mark := range r.marks {
		found := false
		for i := start; i <= end; i++ {
			if strings.Contains(lines[i], mark) {
				s.Marks = append(s.Marks, i+1)
				found = true
			}
		}
		if !found {
			return s, fmt.Errorf("%s: %s has no line with %q", r.file, r.name, mark)
		}
	}
	return s, nil
}

var loadCode = sync.OnceValues(func() (map[string]codeSnippet, error) {
	out := make(map[string]codeSnippet, len(codeRefs))
	for id, ref := range codeRefs {
		s, err := ref.find()
		if err != nil {
			return nil, err
		}
		out[id] = s
	}
	return out, nil
})

func (n *Node) handleCode(w http.ResponseWriter, r *http.Request) {
	code, err := loadCode()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, code)
}

func isAsset(name string) bool {
	switch filepath.Ext(name) {
	case ".js", ".css":
		return true
	}
	return false
}
