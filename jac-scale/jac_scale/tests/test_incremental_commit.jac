"""Unit tests for the incremental dirty-set commit mechanism.

Covers the jaclang-level mechanism (archetype field-write hook -> per-anchor
`__jac_dirty_fields__` + memory `__dirty__` set, TieredMemory.commit flushing
only dirty anchors) end-to-end against a SQLite L3, plus the jac-scale
ScaleTieredMemory.commit that uses the same dirty set. No MongoDB/Redis needed:
ScaleTieredMemory falls back to SqliteMemory when Mongo is unavailable, and the
runtime persistence round-trip is exercised through real spawn/connect/mutate.
"""

import os;
import tempfile;
import from jaclang { JacRuntimeInterface as Jac }
import from jaclang.jac0core.runtime { JacRuntime }
import from jaclang.runtimelib.context { ExecutionContext }
import from jac_scale.memory_hierarchy { ScaleTieredMemory }

node Tweet {
    has content: str = "",
        likes: int = 0;
}

node Profile {
    has name: str = "";
}

"""Build a fresh persistent ExecutionContext (TieredMemory + SQLite L3)."""
def fresh_ctx -> ExecutionContext {
    db_dir = tempfile.mkdtemp();
    JacRuntime.base_path_dir = db_dir;
    ctx = ExecutionContext();
    JacRuntime.set_context(ctx);
    # Flush the freshly-created system_root so tests start with an empty dirty set.
    ctx.mem.commit();
    return ctx;
}

"""Read whether an archetype's incremental dirty-field set holds a field."""
def dirty_fields(anchor: object) -> set {
    arch = anchor.archetype;
    return arch.__dict__.get('__jac_dirty_fields__') or set();
}

"""Force a genuine reload from L3 storage.

Clearing only L1 is not enough: SqliteMemory keeps its own in-process cache, so
a get would return the live object. Clearing the L3 cache too forces a real
deserialize from disk — the only honest test that a write actually persisted.
"""
def hard_reload(mem: object, anchor_id: object) -> object {
    mem.__mem__.clear();
    if mem.l3 is not None {
        mem.l3.__mem__.clear();
    }
    return mem.get(anchor_id);
}

test "a pure read does not mark the anchor dirty" {
    ctx = fresh_ctx();
    mem = ctx.mem;
    rt = ctx.get_root();
    t = Tweet(content="a");
    rt ++> t;
    tid = t.__jac__.id;
    mem.commit();
    assert len(mem.get_dirty()) == 0;
    # Simulate a new request: force a real reload from storage.
    loaded = hard_reload(mem, tid);
    assert loaded is not None;
    assert loaded not in mem.get_dirty();
    assert len(dirty_fields(loaded)) == 0;
    # A read-only commit must write nothing and leave the dirty set empty.
    mem.commit();
    assert len(mem.get_dirty()) == 0;
}

test "a field mutation marks the anchor and the field dirty" {
    ctx = fresh_ctx();
    mem = ctx.mem;
    rt = ctx.get_root();
    t = Tweet(content="a");
    rt ++> t;
    tid = t.__jac__.id;
    mem.commit();
    loaded = hard_reload(mem, tid);
    assert loaded not in mem.get_dirty();
    loaded.archetype.content = "b";
    assert loaded in mem.get_dirty();
    assert 'content' in dirty_fields(loaded);
}

test "commit flushes only dirty anchors and skips clean ones" {
    ctx = fresh_ctx();
    mem = ctx.mem;
    rt = ctx.get_root();
    a = Tweet(content="a");
    rt ++> a;
    b = Tweet(content="b");
    rt ++> b;
    aid = a.__jac__.id;
    bid = b.__jac__.id;
    mem.commit();
    la = hard_reload(mem, aid);
    lb = mem.get(bid);
    # Mutate only b.
    lb.archetype.content = "b2";
    dirty = mem.get_dirty();
    assert la not in dirty;
    assert lb in dirty;
    assert len(dirty) == 1;
    mem.commit();
    assert len(mem.get_dirty()) == 0;
    # a stays "a" (never written), b is updated — proven by a real reload.
    assert hard_reload(mem, aid).archetype.content == "a";
    assert hard_reload(mem, bid).archetype.content == "b2";
}

test "a newly created anchor flushes at commit" {
    ctx = fresh_ctx();
    mem = ctx.mem;
    rt = ctx.get_root();
    t = Tweet(content="fresh");
    rt ++> t;
    tid = t.__jac__.id;
    assert t.__jac__ in mem.get_dirty();
    mem.commit();
    assert hard_reload(mem, tid).archetype.content == "fresh";
}

test "set_topology_index marks the owning root dirty" {
    import from jaclang.runtimelib.topology_index { TopologyIndex }
    ctx = fresh_ctx();
    mem = ctx.mem;
    rt = ctx.get_root();
    root_anchor = rt.__jac__;
    mem.commit();
    assert root_anchor not in mem.get_dirty();
    # Assigning the GTI blob (a private anchor attribute that bypasses the
    # field-write hook) must still mark the root dirty.
    root_anchor.set_topology_index(TopologyIndex());
    assert root_anchor in mem.get_dirty();
}

test "a GTI topology change flushes and survives a reload" {
    os.environ["JAC_INDEX_ENABLED"] = "1";
    ctx = fresh_ctx();
    mem = ctx.mem;
    rt = ctx.get_root();
    rid = rt.__jac__.id;
    # Connecting an edge updates the topology index on the root anchor.
    p = Profile(name="x");
    rt ++> p;
    mem.commit();
    assert len(mem.get_dirty()) == 0;
    # The GTI blob must survive a genuine reload from storage.
    reloaded_root = hard_reload(mem, rid);
    assert reloaded_root is not None;
    assert reloaded_root.topology_index_data is not None;
    os.environ.pop("JAC_INDEX_ENABLED", None);
}

test "load -> mutate -> commit -> reload returns the mutation" {
    ctx = fresh_ctx();
    mem = ctx.mem;
    rt = ctx.get_root();
    t = Tweet(content="orig", likes=0);
    rt ++> t;
    tid = t.__jac__.id;
    mem.commit();
    # Request 1: load (real reload), mutate two fields, commit.
    l1 = hard_reload(mem, tid);
    l1.archetype.content = "edited";
    l1.archetype.likes = 5;
    assert 'content' in dirty_fields(l1);
    assert 'likes' in dirty_fields(l1);
    mem.commit();
    assert len(mem.get_dirty()) == 0;
    # Request 2: reload from storage and verify the mutation persisted.
    l2 = hard_reload(mem, tid);
    assert l2.archetype.content == "edited";
    assert l2.archetype.likes == 5;
}

test "ScaleTieredMemory commit persists dirty anchors and skips reads" {
    db_dir = tempfile.mkdtemp();
    os.environ["JAC_SHELF_DB_PATH"] = os.path.join(db_dir, "scale.sqlite");
    smem = ScaleTieredMemory(use_cache=False);
    # L3 falls back to SqliteMemory when MongoDB is unavailable.
    assert type(smem.l3).__name__ == "SqliteMemory";
    # Persist a new anchor through the real commit path.
    t = Tweet(content="scale");
    anchor = t.__jac__;
    anchor.persistent = True;
    smem.put(anchor);
    assert anchor in smem.get_dirty();
    smem.commit();
    assert len(smem.get_dirty()) == 0;
    tid = anchor.id;
    # Reload from a fresh ScaleTieredMemory on the same database.
    smem2 = ScaleTieredMemory(use_cache=False);
    reloaded = smem2.get(tid);
    assert reloaded is not None;
    assert reloaded.archetype.content == "scale";
    # A pure read must not be dirty, and committing it writes nothing.
    assert reloaded not in smem2.get_dirty();
    smem2.commit();
    assert len(smem2.get_dirty()) == 0;
}
