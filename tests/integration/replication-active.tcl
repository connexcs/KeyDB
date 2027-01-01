start_server {tags {"active-repl"} overrides {active-replica yes}} {
    set slave [srv 0 client]
    set slave_host [srv 0 host]
    set slave_port [srv 0 port]
    set slave_log [srv 0 stdout]
    set slave_pid [s process_id]

    start_server [list overrides [list active-replica yes replicaof [list $slave_host $slave_port]]] {
        set master [srv 0 client]
        set master_host [srv 0 host]
        set master_port [srv 0 port]
    	set master_pid [s process_id]

        # Use a short replication timeout on the slave, so that if there
        # are no bugs the timeout is triggered in a reasonable amount
        # of time.
        $slave config set repl-timeout 5
        $master config set repl-timeout 5

        # Start the replication process...
        $slave slaveof $master_host $master_port
        #note the master is a replica via the config (see start_server above)

        test {Active replicas report the correct role} {
            wait_for_condition 50 100 {
                [string match *active-replica* [$slave role]]
            } else {
                fail "Replica0 does not report the correct role"
            }
            wait_for_condition 50 100 {
                [string match *active-replica* [$master role]]
            } else {
                fail "Replica1 does not report the correct role"
            }
        }

        test {Active replicas propogate} {
            $master set testkey foo
            after 500
            wait_for_condition 50 500 {
                [string match *foo* [$slave get testkey]]
            } else {
                fail "replication failed to propogate"
            }

            $slave set testkey bar
            wait_for_condition 50 500 {
                [string match bar [$master get testkey]]
            } else {
                fail "replication failed to propogate in the other direction"
            }
        }

        test {Active replicas propogate binary} {
            $master set binkey "\u0000foo"
            wait_for_condition 50 500 {
                [string match *foo* [$slave get binkey]]
            } else {
                fail "replication failed to propogate binary data"
            }
        }

        test {Active replicas propogate transaction} {
            $master set testkey 0
            $master multi
            $master incr testkey
            $master incr testkey
            after 5000
            $master get testkey
            $master exec
            assert_equal 2 [$master get testkey]
            after 500
            wait_for_condition 50 500 {
                [string match "2" [$slave get testkey]]
            } else {
                fail "Transaction failed to replicate"
            }
            $master flushall
        }

        test {Replication of EXPIREMEMBER (set) command (Active)} {
            $master sadd testkey a b c d
            wait_for_condition 50 200 {
                [$master debug digest] eq [$slave debug digest]
            } else {
                fail "Failed to replicate set"
            }
            $master expiremember testkey a 1
            after 1000
            wait_for_condition 50 100 {
                [$master scard testkey] eq 3
            } else {
                fail "expiremember failed to work on master"
            }
            wait_for_condition 50 100 {
                [$slave scard testkey] eq 3
            } else {
                assert_equal [$slave scard testkey] 3
            }
            $master del testkey
        }

		test {Replication of EXPIREMEMBER (hash) command (Active)} {
            $master hset testkey a value
            $master hset testkey b value
            wait_for_condition 50 100 {
                [$master debug digest] eq [$slave debug digest]
            } else {
                fail "Failed to replicate set"
            }
            $master expiremember testkey a 1
            after 1000
            wait_for_condition 50 100 {
                [$master hlen testkey] eq 1
            } else {
                fail "expiremember failed to work on master"
            }
            wait_for_condition 50 100 {
                [$slave hlen testkey] eq 1
            } else {
                assert_equal [$slave hlen testkey] 1
            }
            $master del testkey
        }

        test {Replication of EXPIREMEMBER (zset) command (Active)} {
            $master zadd testkey 1 a
            $master zadd testkey 2 b
            wait_for_condition 50 100 {
                [$master debug digest] eq [$slave debug digest]
            } else {
                fail "Failed to replicate set"
            }
            $master expiremember testkey a 1
            after 1000
            wait_for_condition 50 100 {
                [$master zcard testkey] eq 1
            } else {
                fail "expiremember failed to work on master"
            }
            wait_for_condition 50 100 {
                [$slave zcard testkey] eq 1
            } else {
                assert_equal [$slave zcard testkey] 1
            }
        }

        test {keydb.cron replicates (Active) } {
            $master del testkey
	        $master keydb.cron testjob repeat 0 1000000 {redis.call("incr", "testkey")} 1 testkey
         	after 300
    	    assert_equal 1 [$master get testkey]
	        assert_equal 1 [$master exists testjob]
			
			wait_for_condition 50 100 {
				[$master debug digest] eq [$slave debug digest]
			} else {
                fail "KEYDB.CRON failed to replicate"
            }
        	$master del testjob
            $master del testkey
            wait_for_condition 50 1000 {
                [$master debug digest] eq [$slave debug digest]
            } else {
                fail "cron delete failed to propogate"
            }
    	}

        test {Active replicas WAIT} {
            # Test that wait succeeds since replicas should be syncronized
            $master set testkey foo
            $slave set testkey2 test
            assert_equal {1} [$master wait 1 1000] { "value should propogate
                within 1 second" }
            assert_equal {1} [$slave wait 1 1000] { "value should propogate
                within 1 second" }

            # Now setup a situation where wait should fail
            exec kill -SIGSTOP $slave_pid
            $master set testkey fee
            assert_equal {0} [$master wait 1 1000] { "slave shouldn't be
                synchronized since its stopped" }
        }
        # Resume the replica we paused in the prior test
        exec kill -SIGCONT $slave_pid

        test {Active replica expire propogates} {
            $master set testkey1 foo
            wait_for_condition 50 1000 {
                [string match *foo* [$slave get testkey1]]
            } else {
                fail "Replication failed to propogate"
            }
            $master pexpire testkey1 200
            after 1000
            assert_equal {0} [$master del testkey1] {"master expired"}
            assert_equal {0} [$slave del testkey1]  {"slave expired"}

            $slave set testkey1 foo px 200
            after 1000
            assert_equal {0} [$master del testkey1]
            assert_equal {0} [$slave del testkey1]
        }

    test {Active replica expire propogates when source is down} {
        $slave flushall
        $slave set testkey2 foo
        $slave set testkey1 foo
        wait_for_condition 50 1000 {
            [string match *foo* [$master get testkey1]]
        } else {
            fail "Replication failed to propogate"
        }
        $slave expire testkey1 2
        assert_equal {1} [$slave wait 1 500] { "value should propogate
                    within 0.5 seconds" }
        exec kill -SIGSTOP $slave_pid
        after 3000
        # Ensure testkey1 is gone.  Note, we can't do this directly as the normal commands lie to us
        # about what is actually in the dict.  The only way to know is with a count from info
        assert_equal {1} [expr [string first {keys=1} [$master info keyspace]] >= 0]  {"slave expired"}
    }
    
    exec kill -SIGCONT $slave_pid

    test {Active replica merge works when reconnecting} {
        $slave flushall
        $slave set testkey foo
        wait_for_condition 50 1000 {
            [string match *foo* [$master get testkey]]
        } else {
            fail "Replication failed to propogate"
        }
        $slave replicaof no one
        $master replicaof no one
        after 100
        $master set testkey baz
        after 200
        $slave set testkey bar
        after 100
        $slave replicaof $master_host $master_port
        after 1000
        $master replicaof $slave_host $slave_port

        wait_for_condition 50 100 {
            [string match bar [$slave get testkey]]
        } else {
            fail "Replica is not correct"
        }

        wait_for_condition 50 100 {
            [string match bar [$master get testkey]]
        } else {
            fail "Master is not correct"
        }
    }

    test {Active replica merge works with client blocked} {
        $slave flushall
        $slave replicaof no one
        $master replicaof no one
        after 100
        set rd [redis_deferring_client]
        $rd blpop testlist 0
        $slave lpush testlist foo
        
        #OK Now reconnect
        $slave replicaof $master_host $master_port
        $master replicaof $slave_host $slave_port
        after 1000

        $rd read
    } {testlist foo}

    test {Active replica different databases} {
        $master select 3
        $master set testkey abcd
        $master select 2
        $master del testkey
        $slave select 3
        wait_for_condition 50 1000 {
            [string match abcd [$slave get testkey]]
        } else {
            fail "Replication failed to propogate DB 3"
        }
    }
}

foreach mdl {no yes} {
    foreach sdl {disabled swapdb} {
        start_server {tags {"active-repl"} overrides {active-replica yes}} {
            set master [srv 0 client]
            $master config set repl-diskless-sync $mdl
            set master_host [srv 0 host]
            set master_port [srv 0 port]
            r set masterkey foo
            start_server {overrides {active-replica yes}} {
                test "Active replication databases are merged, master diskless=$mdl, replica diskless=$sdl" {
                    r config set repl-diskless-load $sdl
                    r set slavekey bar
                    r replicaof $master_host $master_port
                    
                    wait_for_condition 50 400 {
                        [string match *state=online* [$master info]]
                    } else {
                        fail "Replica never came online"
                    }
                    
                    assert_equal bar [r get slavekey]
                    assert_equal foo [r get masterkey]
                }
            }
        }
    }
}
}

start_server {tags {"active-repl"} overrides {active-replica yes}} {
    set slave [srv 0 client]
    set slave_host [srv 0 host]
    set slave_port [srv 0 port]
    start_server {tags {"active-repl"} overrides { active-replica yes}} {
        r set testkeyB bar
        test {Active Replica Merges Database On Sync} {
            $slave set testkeyA foo
            r replicaof $slave_host $slave_port
	    wait_for_condition 50 1000 {
                [string match *active-replica* [r role]]
            } else {
                fail "Replica did not connect"
            }
	    wait_for_condition 50 1000 {
		[string match "2" [r dbsize]]
            } else {
                fail "key did not propogate"
            }
	}
    }
}

start_server {tags {"active-repl"} overrides {active-replica yes}} {
    set master [srv 0 client]
    set master_host [srv 0 host]
    set master_port [srv 0 port]
    test {REPLICAOF no one in config properly clears master list} {
        start_server [list overrides [list "replicaof" "$master_host $master_port" "replicaof" "no one" "replicaof" "$master_host $master_port"]] {
            wait_for_condition 50 100 {
                [string match {*role:slave*} [[srv 0 client] info replication]] &&
                [string match "*master_host:$master_host*" [[srv 0 client] info replication]] &&
                [string match "*master_port:$master_port*" [[srv 0 client] info replication]]
            } else {
                fail "Replica did not properly connect to master"
            }
        }
	}
}

start_server {tags {"active-repl"} overrides {active-replica yes save "" use-fork no}} {
    set peer [srv 0 client]
    set peer_host [srv 0 host]
    set peer_port [srv 0 port]
    start_server {overrides {active-replica yes save ""}} {
        test {Active replicas agree on a kept TTL while one holds a snapshot} {
            r replicaof $peer_host $peer_port
            $peer replicaof [srv 0 host] [srv 0 port]
            foreach client [list [srv 0 client] $peer] {
                wait_for_condition 50 200 {
                    [string match {*master_link_status:up*} [$client info replication]]
                } else {
                    fail "Active replicas did not connect"
                }
            }

            r set here 1 ex 1000
            r set there 1 ex 1000
            r set float 1 ex 1000
            wait_for_condition 50 100 {
                [$peer exists here there float] == 3
            } else {
                fail "Keys did not propagate"
            }

            # Only the peer holds a snapshot
            $peer debug populate 1000 pad
            $peer config set rdb-key-save-delay 1000
            $peer bgsave
            r set here new keepttl
            $peer set there new keepttl
            # This is replicated as a SET with KEEPTTL
            r incrbyfloat float 1
            wait_for_condition 50 10 {
                [$peer get here] eq {new} && [r get there] eq {new} && [$peer get float] eq {2}
            } else {
                fail "SET did not propagate"
            }
            assert_equal 1 [status $peer rdb_bgsave_in_progress]
            $peer config set rdb-key-save-delay 0
            waitForBgsave $peer

            foreach key {here there float} {
                assert_range [r ttl $key] 900 1000
                assert_range [$peer ttl $key] 900 1000
            }
        }

        test {Active replicas agree on a SET with KEEPTTL of an expired key} {
            foreach client [list [srv 0 client] $peer] {$client debug set-active-expire 0}
            r set expired old px 300
            wait_for_condition 20 10 {
                [$peer exists expired] == 1
            } else {
                fail "Key did not propagate"
            }
            after 350
            r set expired new keepttl
            r set marker 1
            wait_for_condition 50 100 {
                [$peer get marker] eq {1}
            } else {
                fail "SET did not propagate"
            }
            foreach client [list [srv 0 client] $peer] {
                assert_equal {new -1} [list [$client get expired] [$client ttl expired]]
                $client debug set-active-expire 1
            }
        }
    }
}

start_server {tags {"active-repl"} overrides {active-replica yes}} {
    set peer [srv 0 client]
    set peer_host [srv 0 host]
    set peer_port [srv 0 port]
    start_server {overrides {active-replica yes}} {
        proc wait_link_up {client} {
            wait_for_condition 100 100 {
                [status $client master_link_status] eq {up}
            } else {
                fail "Replication link did not come up"
            }
        }

        # Restart the inner server and write 40 keys to it before any link is
        # up. Neither server has a password, so sending one makes a handshake
        # fail before PSYNC, which holds both links down.
        proc restart_and_write_before_link {peer prefix} {
            r config set masterauth wrong
            $peer config set masterauth wrong
            r config rewrite
            restart_server 0 true false
            for {set i 10} {$i < 50} {incr i} {
                r set $prefix$i x
            }
            assert_equal down [status r master_link_status]
            assert_equal 0 [status r connected_slaves]
        }

        # Connect the restarted server first and its peer second. The order
        # matters: a peer that asks first may get a full resync, which would
        # hide lost writes.
        proc release_link {client} {
            $client config set masterauth ""
            wait_link_up $client
        }

        proc assert_same_keys {peer count} {
            wait_for_condition 50 100 {
                [$peer dbsize] == $count && [r debug digest] eq [$peer debug digest]
            } else {
                fail "Expected $count keys on both, got [r dbsize] and [$peer dbsize] on the peer"
            }
        }

        test {Writes accepted after a restart but before the first link is up reach the peer} {
            r replicaof $peer_host $peer_port
            $peer replicaof [srv 0 host] [srv 0 port]
            wait_link_up r
            wait_link_up $peer
            r set warm 1
            assert_same_keys $peer 1

            restart_and_write_before_link $peer early
            release_link r
            release_link $peer
            assert_same_keys $peer 41
            assert_equal 0 [status r sync_full] "peer needed a full resync"
        }

        test {A link dropped after the restart still resumes with a partial resync} {
            r client kill type replica
            r set after_drop 1
            assert_same_keys $peer 42
            assert_equal 0 [status r sync_full] "peer needed a full resync"
            assert_equal 2 [status r sync_partial_ok]
        }

        test {A peer restarted after us still resumes with a partial resync} {
            $peer config rewrite
            restart_server -1 true false
            set peer [srv -1 client]
            wait_link_up r
            wait_link_up $peer
            r set after_peer_restart 1
            assert_same_keys $peer 43
            assert_equal 0 [status r sync_full] "peer needed a full resync"
        }

        test {A delete reaches the peer after the restarted server had to full resync} {
            restart_and_write_before_link $peer again
            # Overrun the peer's backlog, so that we need a full resync
            $peer config set repl-backlog-size 16kb
            $peer set big [string repeat x 20000]
            set full [status $peer sync_full]
            release_link r
            assert_equal [expr {$full+1}] [status $peer sync_full]
            r del warm

            # If the peer needed one too it would keep the deleted key
            release_link $peer
            assert_same_keys $peer 83
            assert_equal 0 [$peer exists warm]
            assert_equal 0 [status r sync_full] "peer needed a full resync"
            $peer config set repl-backlog-size 1mb
        }

        test {A peer ahead of the RDB we restarted from gets the new writes} {
            # Leave an old RDB behind, as after a crash. The keys have the same
            # length as the ones written after the restart, so resuming from
            # the peer's own offset would skip whole commands unnoticed.
            r save
            r config set save ""
            for {set i 10} {$i < 30} {incr i} {
                r set older$i x
            }
            assert_same_keys $peer 103
            restart_and_write_before_link $peer newer
            release_link r
            release_link $peer
            assert_same_keys $peer 143
        }
    }
}
