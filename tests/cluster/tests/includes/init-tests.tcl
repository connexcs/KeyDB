# Initialization tests -- most units will start including this.

test "(init) Restart killed instances" {
    foreach type {redis} {
        foreach_${type}_id id {
            if {[get_instance_attrib $type $id pid] == -1} {
                puts -nonewline "$type/$id "
                flush stdout
                restart_instance $type $id
            }
        }
    }
}

test "Cluster nodes are reachable" {
    foreach_redis_id id {
        # Every node should be reachable.
        wait_for_condition 1000 50 {
            ([catch {R $id ping} ping_reply] == 0) &&
            ($ping_reply eq {PONG})
        } else {
            catch {R $id ping} err
            fail "Node #$id keeps replying '$err' to PING."
        }
    }
}

test "Cluster nodes hard reset" {
    foreach_redis_id id {
        if {$::valgrind} {
            set node_timeout 10000
        } else {
            set node_timeout 3000
        }
        catch {R $id flushall} ; # May fail for readonly slaves.
        R $id MULTI
        R $id cluster reset hard
        R $id cluster set-config-epoch [expr {$id+1}]
        R $id EXEC
        R $id config set cluster-node-timeout $node_timeout
        R $id config set cluster-slave-validity-factor 10
        R $id config rewrite
    }
}

test "Cluster Join and auto-discovery test" {
    # Join node 0 with 1, 1 with 2, ... and so forth.
    # If auto-discovery works all nodes will know every other node
    # eventually.
    set ids {}
    foreach_redis_id id {lappend ids $id}
    # CLUSTER MEET is attempted once and dropped if the handshake takes longer
    # than the node timeout, which happens when the target still has a queue of
    # stale bus connections to get through. Repeat it until the mesh is formed.
    # Nodes still in handshake don't count: they may be duplicates from a retry.
    set joined 0
    for {set attempt 0} {$attempt < 10 && !$joined} {incr attempt} {
        if {$attempt > 0} { puts -nonewline "(retrying MEET) "; flush stdout }
        for {set j 0} {$j < [expr [llength $ids]-1]} {incr j} {
            set a [lindex $ids $j]
            set b [lindex $ids [expr $j+1]]
            set b_port [get_instance_attrib redis $b port]
            R $a cluster meet 127.0.0.1 $b_port
        }
        for {set tick 0} {$tick < 100 && !$joined} {incr tick} {
            set joined 1
            foreach_redis_id id {
                set known 0
                foreach n [get_cluster_nodes $id] {
                    if {![has_flag $n handshake]} {incr known}
                }
                if {$known != [llength $ids]} {set joined 0; break}
            }
            if {!$joined} {after 50}
        }
    }
    if {!$joined} {fail "Cluster failed to join into a full mesh."}
}

test "Before slots allocation, all nodes report cluster failure" {
    assert_cluster_state fail
}
