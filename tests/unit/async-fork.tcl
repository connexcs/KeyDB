# A fork waits until every running thread reaches a safe point. The async
# workers used to wait for that fork while holding the lock of their job queue,
# which another worker needed in order to finish, so the server hung for good.
# A high hz reaps the children faster, which allows more forks per second.
start_server {tags {"async-fork"} overrides {save "" server-threads 4 hz 500}} {
    test {Forking while the async workers are busy does not hang the server} {
        r debug populate 10000

        # KEYS runs on the async workers, and the writes give them garbage to
        # collect as well
        set bench "src/keydb-benchmark -s [srv unixsocket] -n 1000000000"
        set pids [exec {*}$bench -c 12 keys nosuchkey* > /dev/null &]
        lappend pids [exec {*}$bench -c 4 -r 10000 set key:__rand_int__ v > /dev/null &]

        # Read the replies without blocking, so that a hang fails this test
        # instead of stalling the whole suite
        set rd [redis_deferring_client]
        set fd [$rd channel]
        fconfigure $fd -blocking 0

        set forks 0
        set error {}
        set start [clock milliseconds]
        while {$error eq {} && [clock milliseconds]-$start < 20000} {
            $rd bgsave
            set sent [clock milliseconds]
            while {[gets $fd line] < 0} {
                if {[eof $fd]} {
                    set error "Server closed the connection after $forks forks"
                    break
                }
                if {[clock milliseconds]-$sent > 15000} {
                    set error "Server hung after $forks forks"
                    break
                }
                after 1
            }
            if {[string match "+*" $line]} {incr forks}
        }
        foreach pid $pids {catch {exec kill -9 $pid}}
        if {$error ne {}} {fail $error}
        $rd close

        # Make sure there was something to race with
        assert_morethan $forks 10
        assert_match {*calls=*} [cmdrstat keys r]
        r ping
    } {PONG}
}
