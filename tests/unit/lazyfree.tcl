start_server {tags {"lazyfree"}} {
    test "UNLINK can reclaim memory in background" {
        set orig_mem [s used_memory]
        set args {}
        for {set i 0} {$i < 200000} {incr i} {
            lappend args $i
        }
        r sadd myset {*}$args
        assert {[r scard myset] == 200000}
        set peak_mem [s used_memory]
        assert {[r unlink myset] == 1}
        assert {$peak_mem > $orig_mem+1000000}
        wait_for_condition 50 100 {
            [s used_memory] < $peak_mem &&
            [s used_memory] < $orig_mem*2
        } else {
            fail "Memory is not reclaimed by UNLINK"
        }
    }
}

start_server {tags {"lazyfree"}} {
    test "FLUSHDB ASYNC can reclaim memory in background" {
        set orig_mem [s used_memory]
        set args {}
        for {set i 0} {$i < 200000} {incr i} {
            lappend args $i
        }
        r sadd myset {*}$args
        assert {[r scard myset] == 200000}
        set peak_mem [s used_memory]
        r flushdb async
        assert {$peak_mem > $orig_mem+1000000}
        wait_for_condition 50 100 {
            [s used_memory] < $peak_mem &&
            [s used_memory] < $orig_mem*2
        } else {
            fail "Memory is not reclaimed by FLUSHDB ASYNC"
        }
    }
}

# A snapshot (here a BGSAVE that doesn't fork) keeps the keys out of the main
# dict, so a flush has to detach the snapshot too.
start_server {tags {"lazyfree"} overrides {save "" use-fork no}} {
    proc hold_snapshot {} {
        r config set rdb-key-save-delay 1000
        r bgsave
        assert_equal 1 [s rdb_bgsave_in_progress]
    }

    foreach {flush_name flush_cmd lazy} {
        {FLUSHALL ASYNC} {flushall async} no
        {FLUSHDB ASYNC} {flushdb async} no
        {FLUSHALL with lazyfree-lazy-user-flush} {flushall} yes
        {FLUSHALL SYNC} {flushall sync} no
        {FLUSHDB SYNC} {flushdb sync} no
    } {
        test "$flush_name empties the database while a snapshot is held" {
            r flushall sync
            r config set lazyfree-lazy-user-flush $lazy
            r debug populate 1000
            foreach key {a b c} {r set $key old ex 1000}
            hold_snapshot
            # Changes made after the snapshot must not come back either
            r del a
            r set b changed ex 1000

            r {*}$flush_cmd
            assert_equal 0 [r dbsize]
            assert_equal {} [r get c]
            assert_equal {} [r keys *]
            assert_equal {} [r randomkey]

            # Reuse the names of flushed keys, with and without a TTL
            r set a new
            r set c new ex 1000
            r set d new ex 1000
            assert_equal 1 [r del d]
            assert_match {*:keys=2,expires=1,*} [r info keyspace]

            r config set rdb-key-save-delay 0
            waitForBgsave r

            assert_equal {a c} [lsort [r keys *]]
            assert_equal 2 [r dbsize]
            assert_equal new [r get a]
            assert_equal -1 [r ttl a]
            assert_range [r ttl c] 900 1000
            assert_equal 1 [r persist c]
            assert_match {*:keys=2,expires=0,*} [r info keyspace]
            assert_equal 2 [r del a c]
            assert_equal 0 [r dbsize]
        }
    }

    test {FLUSHDB ASYNC works while two nested snapshots are held} {
        r flushall sync
        r debug populate 1000
        r set old old ex 1000
        # This pattern takes a long time to match this name
        r set [string repeat a 27] old ex 1000
        hold_snapshot

        # KEYS holds a second snapshot, as the first one lacks this write
        set rd [redis_deferring_client]
        $rd set newer old ex 1000
        $rd read
        $rd keys *a*a*a*a*a*a*a*a*a*a*b
        wait_for_condition 100 10 {[s blocked_clients] == 1} else {
            fail "KEYS did not start"
        }

        r flushdb async
        r set new new ex 1000
        assert_equal 1 [r dbsize]
        # Both snapshots were held all along
        assert_equal 1 [s blocked_clients]
        assert_equal 1 [s rdb_bgsave_in_progress]

        # KEYS finishes first, then the BGSAVE
        assert_equal {} [$rd read]
        $rd close
        assert_equal {new} [r keys *]
        assert_equal 1 [s rdb_bgsave_in_progress]
        r config set rdb-key-save-delay 0
        waitForBgsave r

        assert_equal {new} [r keys *]
        assert_equal 1 [r dbsize]
        assert_match {*:keys=1,expires=1,*} [r info keyspace]
        assert_equal 1 [r del new]
        assert_equal 0 [r dbsize]
    }
}

# With swapdb the replica keeps its old data in a snapshot during the load
start_server {tags {"lazyfree"} overrides {save ""}} {
    set replica [srv 0 client]
    $replica config set repl-diskless-load swapdb
    $replica config set replica-lazy-flush yes
    $replica set stale old ex 1000
    start_server {overrides {save ""}} {
        test {A full sync with replica-lazy-flush and swapdb drops the old keys} {
            r set fresh new ex 1000
            $replica replicaof [srv 0 host] [srv 0 port]
            wait_for_condition 50 200 {
                [string match {*master_link_status:up*} [$replica info replication]]
            } else {
                fail "Replica did not connect"
            }
            assert_equal {fresh} [$replica keys *]
            assert_equal 1 [$replica dbsize]
            assert_match {*:keys=1,expires=1,*} [$replica info keyspace]
        }
    }
}
