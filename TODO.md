# TODO
1. [Done] The swig_api.cpp flat view verified at every site [26-07-2026] Nr 8

2. [Done] Audit of the other commands that could open an empty array [26-07-2026] Nr 7

3. [Done] The length parameter is gone from end_array [26-07-2026] Nr 6

4. [Done] rpc_caller and vk_caller reconciled on the discarded array [26-07-2026] Nr 9

5. [Done] Out of bounds read in both glob matchers [26-07-2026] Nr 1

6. [Done] VALUES globs over values and answers with keys [26-07-2026] Nr 2

7. [Done] HELLO implemented for RESP2, protocol 3 refused with NOPROTO [26-07-2026] Nr 3

8. [Done] SCAN threading and service queueing reviewed [26-07-2026] Nr 10

9. [Done] RESP3 support, so a default configured client connects [26-07-2026] Nr 4

10. [Done] HELLO AUTH runs the real AUTH and takes its OK back [26-07-2026] Nr 5

11. [Done] ZCOUNT registered, the other three documented as deliberate [26-07-2026] Nr 11

12. [Done] The asynchronous call path started a second read chain [26-07-2026] Nr 12

13. [Done] Same defect as entry 12, diagnosed there [26-07-2026] Nr 12


14. [Done] The filtered key borrowed a shared per thread buffer [01-08-2026] Nr 14

15. [Done] The hash set looked keys up through a thread_local side channel [01-08-2026] Nr 13

16. [Done] The lower bound trace was read back out of a thread_local [01-08-2026] Nr 15

17. [Done] Remaining API files converted onto the sharding layer [01-08-2026] Nr 17

18. [Done] SCAN cursor split between the connection and the store [01-08-2026] Nr 18

19. [Done] Sharding layer defined and keys_api converted onto it [01-08-2026] Nr 16

20. [Done] One lock order, written down once [09-08-2026] Nr 42
21. [Done] SIZE and HEAPBYTES relaxed to read locks [01-08-2026] Nr 19

22. [Done] Every command moved into a {category}_api file [01-08-2026] Nr 25

23. [Done] CLIENT LIST implemented [01-08-2026] Nr 22

24. [Done] Redis configuration names, and the other CONFIG subcommands [01-08-2026] Nr 23

25. [Done] PING renamed to RPING and redis's PING added [01-08-2026] Nr 24

26. INFO with no arguments answers "not implemented". INFO <section> works - memory,
    commandstats and the rest - but the bare form every client sends on connect, and
    that redis-cli's own INFO uses, falls through to the error at the end of
    barch::INFO. Found while testing CONFIG RESETSTAT. What is uncertain is only which
    sections the default should contain: redis returns a documented default set rather
    than everything, so settle by checking what redis-py's INFO parser and redis-cli
    expect to find, then join those sections.

27. [Done] All logging converted to lzr_log [02-08-2026] Nr 28

28. [Done] Variable would not take an unsigned type narrower than 64 bits [02-08-2026] Nr 29

29. General compilation speedup. Converting the logger took 0.65s of includes out of
    every translation unit and moved a real file only 2 to 6% (DONE 28), which says the
    time is spread across the big headers rather than concentrated anywhere obvious. A
    full build is the thing to measure against, not a single file.

    Known starting points, largest first:

      - variable.h is about 1.0s on its own, more than anything else measured. It pulls
        in fast_float, fmt/format.h and a std::variant over eleven alternatives. Two
        specific questions: whether fast_float is needed in the header at all, since the
        conversion helpers it serves are declared rather than defined there, and whether
        the variant has to be visible to every consumer or could sit behind a pointer
        for the files that only pass Variables through.
      - the art headers and asio, which dominate the files that were only 2% faster.
        rpc/server.cpp is the worst in the project at about 4.0s.
      - fmt is now confined to lzr_log.cpp for logging, but variable.h still includes
        fmt/format.h for one call in Variable::to_string.

    Worth doing first, because it turns guessing into measuring: build with
    -ftime-report or -ftime-trace and total the cost per header across the project,
    rather than timing files one at a time as was done for the logger. That will also
    say whether precompiled headers or explicit instantiation would pay, which is a
    different answer from trimming includes.

30. [Done] Ordered range sharding implemented [02-08-2026] Nr 31

31. art::iterator's one argument form - the one that is meant to start at the first key
    in a shard - walks nothing. It finds the tree minimum but never fills the trace list,
    then reads last_node off the empty one. Nothing had noticed because every existing
    caller uses the two argument form; found writing the range repartitioner, which now
    seeds from the shard's own minimum instead (DONE 31). What is uncertain is only
    whether to fix it or delete it: it has no callers, and a walk from the first key is
    already expressible. Settle by checking whether the trace can be filled as cheaply as
    lower_bound fills it, since if it cannot the two argument form is the honest one.

32. Range sharding and replication have not been put in the same room. A rebalance moves
    a key between shards with tree_insert and tree_remove, which do not replicate, on the
    reasoning that where a key physically lives is a local decision and a replica routes
    by its own index built from its own shards. That is self consistent but untested, and
    the question is whether a replica of a range sharded space converges on the same
    partition or merely on the same contents - the second is fine, the first is not
    required, and nothing currently checks which one happens. Settle with a repltest
    variant over a range sharded space.

33. A range sharded space with pull sources is not rebalanced at all - see DONE 31 for
    why the sizes and minimums do not mean what the algorithm needs. It still routes,
    so it works, but it never balances, and a space that silently does not do the thing
    its option asks for is the situation the option was built to avoid. Either the
    algorithm learns about tombstones and upstream keys, or the combination is refused
    the way range sharding without ordered keys already is.

34. The rebalancer's budget and tolerance are constants in range_index.cpp - 64 keys per
    lock pair and 1.25x. Both were chosen in the prototype and neither has been tuned
    against a real workload. The budget in particular is the one that decides how long
    two shards are held still at a time, so it trades rebalancing throughput against
    tail latency, and 64 is a guess that happens to work.

35. docs/DOCUMENTATION-STANDARD.md is written, but nothing conforms to it yet. Most of it
    was extracted rather than invented - barch-docs.html already followed the three block
    spine across all thirteen reference articles without a single exception, and SET.md
    already had most of the command reference shape - so the descriptive half needs no
    work at all. What has work behind it is the handful of rules that were added because
    an audit found defects the existing habits would not have caught.

    Roughly in the order that finds the most defects per hour:

      - Retrofit `<!-- src: -->` citations, article by article. This is less clerical than
        it sounds. An audit of the range sharding article found three defects and all
        three were in exactly the material the citation rule covers, namely a reference
        table row, an error tree entry, and an example nobody had ever run. The other
        twelve articles have not been audited at all, so this is where the unknown
        defects are.
      - Error trees for ref-hash, ref-ordered, ref-list, ref-acl, ref-compression,
        ref-memory, ref-stats, swig-python and swig-lua. Each one needs its failure modes
        read out of the source first, since the section is missing rather than empty.
      - Run every Code matrix pane against a live server. One was already wrong - an
        `INFO SHARD` call sent as a single token, which the handler does not match - and
        it survived because reading is the only thing that has ever checked them. What is
        uncertain is whether this can become a gate in ci/ or has to stay manual, because
        the panes need a server, several of them need two, and some mutate state.
      - Bring the markdown command references up to the eight part shape in section 4. None
        of them carry it in full today. SET.md is closest, which is why it was used as the
        template, but even it lacks the SWIG synonyms section and does not say what
        happens in the cases where the syntax is fine but the request cannot be fulfilled.
      - swig-lua's Endpoint reference block is prose where every other one is a table.
      - Normalise the tab labels to the controlled vocabulary.
      - The docs/*.md migration in section 11. The dispositions are decided per file, and
        the only real care needed is that the five in-scope files README links to - APIS,
        COMPRESSION, PYTHONSERVEREXAMPLE, USECASE and ZFASTRANK - keep working URLs.

    The question section 11 left open - whether command references stay as markdown or
    move into the site - has since been answered in favour of the site. #ref-commands is
    the draft index, generated from the registration tables, and section 4 now describes
    the shape of the per-command entries that go under it. Section 11's migration table
    still stands, but it should be read with that decision already made.

    The index has a detail pane: clicking a command shows what is registered for it and
    its section 4 reference. All hundred and ten now carry that reference - see entry 37
    for what writing them turned up. Reply shapes were taken off a running server wherever
    the command could safely be run and from the handler otherwise. The detail data is a
    JSON blob in the page's script; it was generated, so if the registrations change it
    should be regenerated rather than hand patched.

    What is left on the index is a second pass rather than a first: the eight commands
    that could not be exercised against a live server without disrupting it - the four
    dangerous ones, START, STOP, PULL and RETRIEVE - have their replies from the source
    only, and MULTI, EXEC and the CLIENT subcommands were not exercised at all.

36. [Done] Every Z* command declared an ACL category that does not exist [09-08-2026] Nr 32

37. [Done] The RESP commands that answered with the wrong thing [09-08-2026] Nr 33
38. [Done] Redis compatibility, the behaviour that differed under a shared name [09-08-2026] Nr 37

39. The tests that spawn a valkey-server leak it when they fail. routetest.py, pulltest.py
    and pulldebug.py each start `valkey-server --port 7777 --loadmodule _barch.so` with
    subprocess.Popen and kill it on their last line, with nothing in between to catch an
    exception. Any assertion that fails part way through - which is the normal case while
    something is being worked on - leaves the server running and holding port 7777, and
    the next run of any of the three then cannot bind and waits instead of failing. That
    is what a whole ctest run hanging until its timeout looks like from the outside, and
    the leaked servers sit at zero cpu, so nothing draws attention to them.

    Guarded for now by registering an atexit handler next to each Popen, which fires on a
    failed assertion as well as on a clean exit. That is the small version of the fix and
    it is enough to stop the leak.

    The other half of this turned out to be in test_starter.cpp, which was supposed to
    clear a stale server before each lua test and never did - see DONE 36. So leaked
    servers accumulated and nothing collected them, which is what made the leak matter.

    What is still open is the shape of it: these three tests are the only ones that manage
    an external process, they do it three different ways, and none of them checks that the
    port was actually free before starting. A context manager that owns the process and
    refuses to start when 7777 is already held would remove both the leak and the confusing
    hang that follows it. Worth doing when one of the three is next touched rather than as
    a job of its own.

    Also worth a look while in there: a full ctest run takes longer than fifteen minutes
    on this machine, which is long enough that the per test timeouts are doing nothing and
    a hang is only visible as the whole run being killed. Per test timeouts would attribute
    it.

    [Done] A configure keeps and pins what it already has [22-11-2026] Nr 909 85570a8

    Two more things the same interrupted run showed up:

      - killing a run part way leaves the shard files in the build directory truncated,
        and every python test then aborts on startup with "use after free - no data
        allocated" while loading them. It is a confusing report for what is really a short
        file, and it takes the whole suite down until the .dat files are cleared. Loading
        should recognise a truncated shard and say so.
      - the venv install is itself a test, TestBarchInstallPy, so running one python test
        with ctest -R uses whatever module was last installed rather than what was last
        built. A test can pass or fail against stale code with nothing saying so. Making
        the python tests depend on the install, with set_tests_properties DEPENDS, would
        stop that.

40. [Done] The translation harness, and what it took to make it faithful [10-08-2026] Nr 52

41. [Done] A lock nothing used, compiled out behind _EXPERIMENTAL_ [10-08-2026] Nr 47

42. [Done] A barch abort inside valkey hung the process instead of ending it [09-08-2026] Nr 35

43. Why a shard address read out of a file is invalid in the first place. DONE 35 stopped
    this taking the process down - a shard that will not parse now logs `could not load`
    and is skipped - but something is still producing files the loader cannot read, and a
    skipped shard is silently missing data, which is only tolerable because it happens in
    a build directory rather than to anyone's data.

    What is known: it appears on full ctest runs and not on single tests, and every test
    shares one working directory, CMAKE_BINARY_DIR. 2805 .dat files were sitting there,
    written by several different tests, some of which configure different shard counts
    for the same space name. Two candidates, and they are not exclusive:

      - a loader reading a file another test is still writing. Nothing coordinates access
        to that directory between tests, and save is not atomic as far as the reader is
        concerned - there is no temp-file-and-rename.
      - a space written with one shard count and reopened with another. The file name
        carries the shard number, so a stale nodes_x_5.dat from a run that used more
        shards is still there when a later run uses fewer, and nothing checks that the
        file it opened belongs to the layout it expects.

    Both would be settled by giving each test its own working directory, which is worth
    doing anyway, and the second additionally by writing the shard count and a format
    version into the file header and refusing a mismatch by name rather than by failing
    to parse the contents.

    The other half of DONE 35 that was left alone: several loader threads can still reach
    the failure at once. Throwing makes that harmless where load catches it, but anywhere
    an abort is genuinely right it should be funnelled so the first caller wins and the
    rest are held, rather than four threads racing into a signal handler that cannot take
    them.

    Caught in the act. A valkey-server had been sitting at zero cpu for six minutes with
    all seven threads in futex_do_wait, and the backtraces say exactly what happened:

      - several `barch::shard::load` threads called art::resolve_read_node, went down
        through logical_allocator::basic_resolve into arena::base_hash_arena::get_page_data
        and hit `abort_with("invalid page address")` at sastam.cpp:160. So more than one
        thread called abort() at the same moment.
      - abort raises SIGABRT, and valkey installs sigsegvHandler for it. The handler takes
        a global `signal_handler_lock` at debug.c:2123. Three threads are parked there.
      - the thread that won the lock went on into printCrashReport, doFastMemoryTest,
        killThreads and killMainThread, which calls pthread_join on the main thread -
        debug.c:2023. The main thread is one of the threads blocked acquiring
        signal_handler_lock.

    So the crash handler joins a thread that is waiting for the crash handler's own lock.
    Nothing can make progress, nothing is using cpu, and the process never exits. That is
    the stall, and it is a deadlock between barch's abort and valkey's crash reporter
    rather than anything in barch's own locking.

    Two separate things to fix, and the first is the one that matters:

      - a shard file that does not parse is bad input, not a broken invariant, and calling
        abort() on it is the wrong response. It is especially wrong inside the valkey
        module, because the host's crash handler is not reentrant across threads and turns
        a clean exit into a hang. shard::load should fail, say which file and why, and let
        the caller decide - which is also what would have made the truncated files in the
        build directory report themselves instead of taking the suite down twice.
      - the same abort path is reachable from several loader threads at once, so even
        where aborting is right it should be funnelled through something that lets the
        first caller win and holds the rest, rather than having four threads race into a
        signal handler that cannot take it.

    Worth knowing for next time: this is only visible from inside the process. From the
    outside it looks like a server that will not stop, which is what it was reported as,
    and killing it discards the evidence. If it happens again, trace before killing.

    Still open underneath all this: what made the page address invalid. The files were
    written by the run that was going on at the time, in the build directory that every
    test shares as its working directory, so a loader reading a file another test is still
    writing is the obvious suspect and would explain why this only shows up on full runs.
    Not proven. Giving each test its own directory would settle it and is probably worth
    doing regardless.

44. [Done] Array replies come back wrong through a remote binding [09-08-2026] Nr 40

45. [Done] Translate valkey's tests: string.tcl and keyspace.tcl [09-08-2026] Nr 41

46. [Done] hash.tcl and expire.tcl, and the crash they found [10-08-2026] Nr 53

47. [Done] zset.tcl and list.tcl, and a blocking pop that took the store with it [10-08-2026] Nr 56

48. [Done] INCRBYFLOAT implemented [09-08-2026] Nr 44
49. [Done] WRONGTYPE, as far as it goes without a stored type tag [09-08-2026] Nr 45
50. [Done] Error codes, and a wrong argument count reported for a wrong argument [09-08-2026] Nr 46
51. A compress-all command, to reclaim what the partial writes leave behind.

    APPEND, PREPEND and SETRANGE decompress a value, write into it and store it back
    uncompressed. That is deliberate - compressing on every partial write puts the whole
    value through the dictionary each time, and a value built by repeated SETRANGE would
    pay it on every call, so the latency belongs at the end rather than in the middle. The
    consequence is that a space which sees a lot of partial writes drifts towards
    uncompressed, and nothing ever brings it back.

    So there wants to be something that walks a key space and compresses what is not
    compressed. Points to settle when it is written:

      - explicit command, maintenance thread, or both. The maintenance thread already
        exists for the range rebalancer and runs off the insert path, which is the right
        place for it; an explicit command is easier to reason about and to test. Doing the
        command first and calling it from maintenance later costs nothing.
      - it has to be interruptible and budgeted the way the rebalancer is (DONE 31), or a
        space large enough to be worth compressing is a space large enough for this to
        hold a lock too long. The rebalancer's budget-per-lock-pair shape applies directly.
      - whether it is worth compressing a value at all is a decision the dictionary can
        already make - `dictionary::compress` answers empty when it did not help - so the
        walk keeps whatever it is given when compression does not pay.
      - a counter, so it can be seen doing something: values examined, values compressed,
        bytes saved. statistics::value_bytes_compressed exists and is the obvious place.

    Worth having a number before building it: how much does a realistic workload actually
    leave uncompressed? If partial writes are rare in practice this is not urgent, and
    `INFO` reporting compressed against uncompressed value bytes per space would say so
    and is much cheaper than the walk.

52. [Done] The commands string.tcl and keyspace.tcl expected [09-08-2026] Nr 43

53. [Done] A lead byte per container kind, and the name claimed at creation [10-08-2026] Nr 48

54. [Done] as_composite rewrote the key it was given [10-08-2026] Nr 50

55. [Done] A logical export, so a version bump has somewhere for the data to go [10-08-2026] Nr 61

56. `used_memory_startup` is reported through a clamp, so it moves when it should not.

    `redisinfotest.py` asserts the startup baseline stays put across a write, and it does
    not always. Measured on 09-08-2026, on a clean data directory:

        before: startup=613293744 used=614922302
        after : startup=613293744 used=705851798

    which passes - but only by 1.6 MB out of 613, a third of a percent. The reported value
    is `std::min(get_startup_memory(), used)` at info_api.cpp:158. The accumulated total
    and the current total are close enough that a transient allocation freed between the
    load and the first INFO puts `used` under the accumulated figure, the first read is
    clamped to `used` and the second is not, and the baseline appears to move.

    Two things are worth separating here. The clamp is there because the same test also
    asserts `startup <= used`, so it cannot simply be removed - it would report a baseline
    larger than the memory in use, which is worse than the flake. The real question is why
    the accumulated figure is that close to the total at all.

    `add_startup_memory` (key_space.cpp:210) sums `memory_after - memory_before` for each
    key space as it loads, and the comment there already notices the difficulty: other
    threads allocate at the same time, so a growth measured around one space includes work
    done by another. Summing those deltas double counts, which is exactly how the sum ends
    up level with the total rather than comfortably below it.

    So the fix is probably not at the reporting end. Take one reading of total memory once
    every space has finished loading and record that as the baseline, rather than adding up
    per space differences taken while the loads overlap. That is a single number, it cannot
    exceed the total it was read from, and the clamp then never fires.

    Seen as a suite failure under `ctest -j4`; it does not reproduce standalone, which fits
    a timing sensitive margin rather than a wrong constant.

57. [Done] The two statics TODO 57 named [28-09-2026] Nr 501 212a052

58. [Done] A range over a shard holding one key answered nothing [10-08-2026] Nr 49

59. [Done] What a keyspace command sees when the name holds a collection [10-08-2026] Nr 51

60. [Done] The commands hash.tcl and expire.tcl expect, implemented [10-08-2026] Nr 54

61. [Done] Expiry measured against unix time rather than machine uptime [10-08-2026] Nr 55

62. [Done] HSCAN, and a cursor scoped to a prefix [10-08-2026] Nr 57

63. [Done] The list commands zset.tcl and list.tcl expect, and the two key moves [12-08-2026] Nr 65

64. [Done] Ordered set validation, and two cases that were not what they looked like [10-08-2026] Nr 59

65. [Done] An exclusive lex bound, and the two ends of the range [10-08-2026] Nr 60

66. [Done] The member index had no empty component, so it collided with a real name [10-08-2026] Nr 62

67. [Done] Auto-flush of the current RESP array level [14-08-2026] Nr 75 a98494b

68. [Done] A failed EXPORT leaves an empty file where the old one was [12-08-2026] Nr 64

69. [Done] Per shard statistics, clear and load no longer rewrite the globals [12-08-2026] Nr 63

70. [Done] bloom_t is heap::vector<bool>; the substitution does not break tests [14-08-2026] Nr 73

71. [Done] The command index in docs/index.html does not know the commands from DONE 65 [13-08-2026] Nr 66

72. [Done] Claude-isms in docs/index.html [14-08-2026] Nr 67

73. [Done] User and developer sections in docs/index.html [14-08-2026] Nr 68

74. [Done] art_* tree functions moved into namespace art [14-08-2026] Nr 69

75. [Done] SAVE and RELOAD raced the range rebalancer [14-08-2026] Nr 70

76. [Done] LOAD and SAVEALL raced the range rebalancer [14-08-2026] Nr 71

77. [Done] Stateful sharding is a key space check, not a range-sharding special case [14-08-2026] Nr 72

78. [Done] Git hash on done lines, and a TODO for every code-changing instruction [14-08-2026] Nr 74 a98494b

79. [Done] KEYS writes each key to the socket; auto-flush rolled back [15-08-2026] Nr 76 a98494b

80. [Done] KEYS second walk loads only pages that hit [15-08-2026] Nr 77 29f9160

81. `glob_page_list` is `vector<size_t>` of the page ids that hit. A
    later `vector<bool>` only wins if it can be indexed by page id.
    Those ids are arena keys, not `0..occupied`. They run up to
    `max_allocated_page` and have holes, so a bit per id also counts
    free and never-used pages. Dense shards shrink; sparse ones can
    grow past the `size_t` list. A compressed bitmap is the thing that
    stays small in both cases. Put it behind the typedef when the
    `size_t` list is actually the cost. Do not change the walk.
    Settled when `test/keysstreamtest.py` still answers the same keys
    for an empty match, a selective pattern, and `KEYS *`.

82. [Done] Chaos test for KEYS under restart and memory pressure [15-08-2026] Nr 78 caf3daf

83. [Done] N-gram text index is composite keys, documented [15-08-2026] Nr 79 75e8474

84. [Done] H3 geospatial index is composite keys, documented [15-08-2026] Nr 80 75e8474

85. [Done] Chaos test covers a larger RESP subset, including n-grams [15-08-2026] Nr 81 56cd394

86. [Done] SET at the memory ceiling raises not enough memory [15-08-2026] Nr 82 aaa5449

87. [Done] Luau instruction budget is a slice, not a kill [17-08-2026] Nr 83 78a270e

88. [Done] CI MULTI, DROP deadlock, and foreign write-back [18-08-2026] Nr 84 561b393

89. [Done] Incoming keys can split on a per-space regex [18-08-2026] Nr 85 e668501

90. [Done] key_split feeds $n [18-08-2026] Nr 86 e668501

91. [Done] TestForeign no longer aborts on the write lock [18-08-2026] Nr 87 371d7a9

92. [Done] N-gram frames split on | so the gram keeps its spaces [18-08-2026] Nr 88 4a4b73f

93. [Done] FOREIGN waiter uses a millisecond clock [18-08-2026] Nr 89 10233c2

94. [Done] Idle MySQL and Postgres pool connections have a maximum age [19-08-2026] Nr 90 662969a

95. [Done] cmake --build . failed on barchlua's Lua headers [19-08-2026] Nr 91 662969a

96. [Done] Idle SQL pool drop moved to the key space maintenance thread [19-08-2026] Nr 92 662969a

100. [Done] latch_t is now debuggable_server_lock [20-08-2026] Nr 93 7fa7f38

101. [Done] Deadlock dumps name the latch, holders, and held list [20-08-2026] Nr 94 7fa7f38

102. [Done] CI locktest missing and SpaceThread lock livelock [20-08-2026] Nr 95 8ec4a95

103. [Done] Nested shared self-deadlock under write_intent [20-08-2026] Nr 96 8ec4a95

104. [Done] CI fails compiling Luau on unused parameters [20-08-2026] Nr 97 20ee740

105. [Done] Latch dumps and writer backtraces behind BARCH_LOCK_DEBUG [20-08-2026] Nr 98 bf19ae0

106. [Done] Shared-to-unique upgrade for compress-under-read [20-08-2026] Nr 99 9b33fcb

107. [Done] Coverage CI killed mid-compile (exit 143) [20-08-2026] Nr 100 2612f00

108. [Done] locktest four-reader throughput fails on 2-core CI [21-08-2026] Nr 101 cf5ae9a

109. [Done] GET one lookup and vector_stream memcpy [21-08-2026] Nr 102 b67c1ea

110. [Done] Parser views, shared-lock fast path, GET bulk write [21-08-2026] Nr 103 47d2f19

111. [Done] Command cache, short headers, bulk header, skip empty repl [21-08-2026] Nr 104 47d2f19

112. [Done] Empty bulk RESP parse timed out zadd empty score [21-08-2026] Nr 105 3ca7c3c

113. [Done] More valkey cases, and the zset/expire bugs they found [21-08-2026] Nr 106 cb02f90

114. [Done] ZREVRANK, ZREMRANGEBYRANK, and ZRANGESTORE [22-08-2026] Nr 107 5f7ec85

115. [Done] Translator expansions for remaining zset stubs [22-08-2026] Nr 108 5f7ec85

116. [Done] TestKeys and TestComposites asserted pre-compat answers [22-08-2026] Nr 109 5f7ec85

117. [Done] OrderedSet.revrange sent ZREVRANGE BYSCORE [22-08-2026] Nr 110 5f7ec85

118. [Done] exists_many probed every key twice [22-08-2026] Nr 111 5f7ec85

119. [Done] TTL truncated the seconds, and EXPIRETIME too [22-08-2026] Nr 113 367fe0a

120. [Done] ZUNIONSTORE and ZINTERSTORE stored NaN [22-08-2026] Nr 114 367fe0a

121. [Done] Differential ran all files into one server, and lost a case to its keying [22-08-2026] Nr 116 367fe0a

122. [Done] Put the Z* compatibility plan in Z-COMPAT-PLAN.md. [22-08-2026] Nr 112 367fe0a

123. [Done] WEIGHTS only parsed integers [22-08-2026] Nr 115 367fe0a

124. [Done] WEIGHTS took any number of weights, and named a bad one badly [22-08-2026] Nr 117 367fe0a

125. [Done] Phase 3: BZPOPMIN/BZPOPMAX, and ZPOP's leftover index [22-08-2026] Nr 118 1c17a23

126. [Done] Phase 4 remrange helpers, and an exclusive-bound bug [22-08-2026] Nr 119 1c17a23

127. [Done] blocked_clients, the pop-name foreach, and nested list rendering [22-08-2026] Nr 120 1c17a23


128. [Done] The deferring client, and the two bugs it found [22-08-2026] Nr 122 1c17a23

129. [Done] The string writers and a name that holds a collection [22-08-2026] Nr 126 1c17a23

130. [Done] ACCEPTED reasons pointed at closed TODOs, two were wrong [22-08-2026] Nr 121 1c17a23

131. [Done] MULTI's reply protocol [22-08-2026] Nr 123 1c17a23

132. [Done] Repeated key name in a blocking pop, and the double signal [22-08-2026] Nr 124 1c17a23

133. [Done] A parked client saw inside a transaction, and the lower case EXEC [22-08-2026] Nr 125 1c17a23

134. [Done] Waiters on one key are served in arrival order [22-08-2026] Nr 127 1c17a23

97. LRU compress, and LRU compress-then-evict.

    Two new eviction policies, next to the existing `allkeys-lru` /
    `volatile-lru` ones. The first compresses the LRU victim instead of
    deleting it. The second only deletes a victim that is already
    compressed, so an uncompressed hot-but-aging value gets compressed
    first and only leaves memory on a later pass. Compression itself
    should run without the shard lock: copy the value, compress off the
    lock, then swap it back under the lock if the key has not been
    rewritten in between. `dictionary::compress` already answers empty
    when compression does not pay, so that case keeps the uncompressed
    value.

    Related to 51 (a walk that compresses what partial writes left
    behind) but not the same job. 51 is a bulk reclaim. This is the
    memory-pressure path, driven by the LRU list the way eviction
    already is.

    Open questions, the access one first:

      - when a GET (or anything else that reads the value) hits a
        compressed key under either policy, should it be stored back
        uncompressed, left compressed, or only inflated for the reply?
        Inflating and storing uncompressed is the current SETRANGE
        habit and makes the next GET cheap, but it fights the policy:
        the same key will be compressed again as soon as it ages.
        Leaving it compressed keeps memory down and makes every GET pay
        the inflate. A third option is to inflate into the reply only
        and not rewrite the leaf. Settle by measuring GET latency and
        the compress/inflate churn on a space that actually sits near
        `pre_evict_thresh`, not by guessing.
      - `lru-compress-evict` needs a rule for a victim that will not
        compress (too small, or `dictionary::compress` said no). Evict
        it anyway, skip it, or treat it as already "compressed" for
        the purpose of the second pass? Skipping can livelock the
        sweeper on a space full of incompressible values.
      - names. Redis has no such policy, so these are barch's own.
        `allkeys-lru-compress` / `allkeys-lru-compress-evict` (and the
        volatile pair) would sit next to the existing spellings. Or a
        single `allkeys-lru` with a side switch for what the victim
        does. The first is easier to CONFIG GET. Settle when the
        CONFIG SET / `KSPACE OPTION` surface is designed, not before.
      - the off-lock compress still has to notice a concurrent SET.
        The swap-back is a compare of generation or of the leaf
        pointer; if it lost, the compressed copy is discarded. That
        is the same shape as a lost CAS, and it has to be true or
        this is just eviction with extra copies.

    Not urgent until 51 has a number for how much of a space is
    uncompressed under a real workload. If almost everything is
    already compressed, these policies have nothing to do.

98. [Done] User-defined Luau RESP functions [26-08-2026] Nr 145 9de0165

99. HTTP as a foreign source, on an asynchronous client.

    A new `<name>.foreign` kind, next to `mysql` / `postgres` /
    `luau`, that fills a miss with an HTTP GET (or a configured
    method) rather than a SQL query. Same coalescing and waiter as
    the existing sources: one in-flight request per key, parked
    GET, tomb on a 404, `-ERR FOREIGN` on a transport error. The
    client has to be asynchronous so it does not occupy a foreign
    worker for the whole round trip the way `sql.query` does today.

    httplib is already in `external/include` and is synchronous.
    Asio is already the RPC stack. Those are the two obvious
    libraries; a third would need a reason. Settle the library by
    writing one GET against a local test server and seeing whether
    the waiter, the query timeout, and cancellation on UNLOAD all
    still mean what they mean for SQL.

    Other points, once the library is picked:

      - the request. URL template with the same `?` / `$n` / `$$`
        macros as `foreign_query`, plus optional headers. A password
        in a header is the same secret problem as `foreign_dsn`:
        `file:` or `env:`, never the replicated configuration
        space.
      - which status codes are a miss (tomb) and which are an error.
        404 is the obvious miss. 204, 410, 301, 5xx are not obvious.
        A source that returns 200 with an empty body is another.
      - TLS. The RPC path already has certificates. Reuse them, or
        give the space its own, or talk HTTP only. Talking HTTP only
        is not acceptable for anything that carries a token.
      - pooling. SQL has `foreign_pool_size` and idle max age.
        HTTP/1.1 connections and HTTP/2 streams are a different
        pool, but the same knobs should still mean "how many
        concurrent calls" and "do not keep a dead socket".

135. ACL rights per key space, through KSPACE ACL.

    An ACL is a set of categories and nothing else. `AUTH` walks
    `user:cat:<user>:<cat>` out of the auth shard, `cats2vec` turns
    it into a bitvector, and `is_authorized` at
    asio_resp_session.h:188 compares that against the command's own
    vector. No part of it mentions a key space, so a user who may
    SET may SET in every space there is, and a space is not a
    boundary anyone can be kept inside.

    The surface is a KSPACE subcommand that varies a user's bitmap
    for one space, taking the same flags `ACL SETUSER` already
    takes:

        KSPACE ACL [KSNAME] SETUSER default -read -write +function

    which is anonymous users kept from writing or reading functions
    in that space while still being allowed to run them. KSNAME
    absent means the selected space.

    Verb first, name after, because every other KSPACE subcommand
    puts its verb at spos 1 and `kspace_spec::parse_options` reads
    it there - `EXIST`, `OPTION`, `DEPENDS`. `KSPACE KS1 ACL ...`
    with the name first is the other way round and would need a
    look-ahead, and it is ambiguous against a space that is
    actually called `acl`. With the verb first the optional name is
    unambiguous, since what follows it is always SETUSER, GETUSER
    or DEL.

    Why this composes with the function categories in 98's K, which
    is what makes the example above work at all:

      - invoking a user-defined function needs `function` and
        nothing else, because that is what its own declared cats
        default to.
      - SETF is `{"write","data","function"}` and GETF is
        `{"read","data","function"}`.

    So `-read -write +function` is exactly execute-only: SETF loses
    `write`, GETF loses `read`, the function itself keeps the one
    category it needs. Any nested `call` inside that function is
    checked against the same user and the same space, so an
    execute-only user running a function that calls GET is refused
    at the GET - a function cannot be used to launder a right its
    caller does not have.

    How the two bitmaps combine. The per-space entry is a set of
    explicit `+`/`-` overrides, not a replacement map: resolution
    starts from the user's global vector and applies the space's
    overrides on top. That falls out of what `acl_spec::parse_set`
    already builds - `cat[name] = (*value == '+')` - and it answers
    the default question the cheap way: a space with no entry
    leaves the user exactly as they are today, so nothing that
    works now breaks.

    Worth being explicit that this means a space rule can widen as
    well as narrow. `+function` on KS1 grants it there even if the
    user is globally without it, which is what makes "execute
    functions in KS1 only" expressible, and is the sort of thing a
    reviewer should not have to infer.

    Where it resolves. AUTH knows the user but not the space, so it
    loads that user's per-space overrides at the same time as their
    categories - spaces are few - into a small map on the caller
    keyed by canonical space name, and the check picks the vector
    out of it by `caller.kspace()`.

    That fixes the hazard that would otherwise sink this: today
    `run_params` caches the authorization result together with the
    command lookup, keyed on the command name alone, `prev_cn` plus
    `ic`, calling `is_authorized` only when the name changes. A
    right that depends on the space makes that cache wrong -
    `KS1:GET` then `KS2:GET` is one name and two answers. The fix is
    small, because `run_params` already knows when the space
    changed: it sets `should_reset_space` around a `space:CMD`
    prefix. Drop the cached authorization whenever the space
    changes, or key it on (name, space).

    Storage follows the existing shape one level down -
    `user:space:<user>:<space>:<cat>` - so the same prefix walk
    reads it. `>secret` is refused in the KSPACE form: a secret
    belongs to the user, not to their rights in one space.

    Built. `KSPACE ACL [KSNAME] SETUSER alice -read -write +function`
    writes `user:space:<user>:<space>:<cat>`, AUTH reads a user's
    overrides at the same time as their categories, and
    `caller::get_space_acl()` is the global vector with that
    space's differences applied. A space with no rule answers the
    global vector itself, so a user nobody has written a rule for
    costs nothing and behaves exactly as before.

    Three things worth recording out of building it:

      - the hazard was real and was where it was expected. The
        authorization check sat *inside* the lookup cache -
        `if (prev_cn != cn) { find; if (!authorized) refuse; }` -
        so a repeated command name was never checked again. Fine
        while rights were global, wrong the moment they vary: the
        test does open:SET, shut:SET, open:SET on one connection
        and each has to answer for itself. The check now runs per
        command; the resolution is what is cached, once per space
        change rather than per command.
      - a SETUSER states a space's whole rule rather than adding
        to it. Otherwise the rule accumulates and you have to read
        it back to know what a new one means.
      - `>secret` is refused per space: a secret belongs to the
        user, not to their rights in one place. `~pattern` is
        refused too, per 136.

    Still to answer:

      - `~pattern` filters, now refused rather than silently
        dropped - see 136. Implementing key-level rights for real
        is a separate job.
      - replication is the one that still matters. docs/ACL.md
        says outright that acl data does not replicate, and the
        auth store is a standalone `barch::shard` rather than a
        key space, so a per space rule reaches no replica. That
        was true of categories before this and is not made worse,
        but per space rights make it more obviously wrong.
      - docs/ACL.md needs the KSPACE ACL form, and its list of
        thirteen categories is now fourteen with `function`.
      - spaces that come and go. A rule naming a space that does
        not exist yet, and a space dropped by UNLOAD while a user
        holds rules on it. Keeping the rule is probably right,
        since the name can come back.
      - replication. docs/ACL.md says outright that acl data is
        stored separately and does not replicate, and the auth
        store is a standalone `barch::shard` called "auth" built in
        auth_api.cpp rather than a key space. Per-space rights are
        worth little if a replica cannot see them, so that gap has
        to be closed here or the limitation stated in the docs.
      - GETUSER for a space, and whether plain `ACL GETUSER` should
        show that space overrides exist. A right that is invisible
        in the obvious place is a right nobody will remember.

    Docs: docs/ACL.md says there are thirteen categories and lists
    them. `function` from 98's K makes fourteen, and the KSPACE ACL
    form wants its own section beside the `ACL` one.

136. [Done] ACL SETUSER accepted ~pattern and dropped it [22-08-2026] Nr 128 1c17a23

137. [Done] Live reload, settled by the compile epoch [06-09-2026] Nr 234 527bfe8

138. [Done] art::iterator::last() finds nothing in a single key tree [24-08-2026] Nr 129 1fee45f

139. [Done] foreign_script kept Luau source in the configuration space [25-08-2026] Nr 130 4761263

140. [Done] barch.call built a whole caller per command [25-08-2026] Nr 131 9d612c8

141. [Done] barch.space.NAME rebuilt a store interface per call [25-08-2026] Nr 132 9d612c8

142. [Done] SQL foreign tests wrote Luau source into foreign_script [25-08-2026] Nr 133 9d612c8

143. [Done] A function returning nothing took the server down [26-08-2026] Nr 134 9d612c8

144. [Done] Wall clock deadline documented, and two stale doc claims [26-08-2026] Nr 137 9d612c8

145. [Done] Keys are strings, in and out [26-08-2026] Nr 138 9d612c8

146. [Done] Stored functions are documented [26-08-2026] Nr 139 d99231f

147. [Done] Nested script calls are bounded [26-08-2026] Nr 140 d99231f

148. [Done] store.get tells a cached miss from an absent key [26-08-2026] Nr 141 d99231f

149. [Done] FLUSHALL leaves the configuration space alone [26-08-2026] Nr 142 d99231f

150. [Done] One Luau state per session, not per session and space [26-08-2026] Nr 143 d99231f

151. [Done] Luau memory is in the statistics [26-08-2026] Nr 144 d99231f

152. [Done] Ordered ART GET: two failed speedups, two correctness fixes [27-08-2026] Nr 146 1b1be6b

153. [Done] GET lower_bound on a stack path, not the heap trace list [27-08-2026] Nr 147 1b1be6b

154. [Done] Hybrid ART plus hash index [27-08-2026] Nr 148 1b1be6b

155. [Done] Hybrid keys as the default [27-08-2026] Nr 149 1b1be6b

156. [Done] Private one-shard ART for Luau [27-08-2026] Nr 150 1b1be6b

157. [Done] HNSW stored functions over Levenshtein [27-08-2026] Nr 151 1b1be6b

158. [Done] Git-driven functions from a checkout [27-08-2026] Nr 152 d045bf8

159. [Done] Non-luau checkout files become keys [27-08-2026] Nr 153 0e88261

160. [Done] Colon is the builtin, a dotted name is the stored function [28-08-2026] Nr 154 62b2324

161. [Done] MYSPACE:HNSW.SET is colon then dot [28-08-2026] Nr 155 62b2324

162. [Done] Space-aware require [28-08-2026] Nr 156 bea392b

163. [Done] Function sync require in a scratch space [28-08-2026] Nr 157 3c3548a

164. [Done] NumKong f64/f32/f16/bf16 in Luau [30-08-2026] Nr 158 5d27f3c

165. [Done] Luau nk vector slice [30-08-2026] Nr 159 5d27f3c

166. [Done] nk vectors are 0-based [30-08-2026] Nr 160 5d27f3c

167. [Done] nk vectors are 1-based like Luau [30-08-2026] Nr 161 5d27f3c

168. [Done] nk vector conversion constructors [30-08-2026] Nr 162 5d27f3c

169. [Done] nk vectors from a barch value buffer [30-08-2026] Nr 163 5d27f3c

170. [Done] nk vector dot, cosine, Euclidean [30-08-2026] Nr 164 5d27f3c

171. [Done] nk vector sum and average [30-08-2026] Nr 165 5d27f3c

172. [Done] Git function sync pin to a commit [30-08-2026] Nr 166 5d27f3c

173. [Done] simdjson in Luau [30-08-2026] Nr 167 5d27f3c

174. [Done] Crow HTTP for stored Luau [30-08-2026] Nr 168 7efe967

175. [Done] HTTP example README and deploy.py [30-08-2026] Nr 169 7efe967

176. [Done] transport() kind http vs resource [30-08-2026] Nr 170 7efe967

177. Full-path HTTP example with a foreign MySQL or Postgres space. An HTTP
    resource reads a barch key, and a miss (or the first access) goes to
    the foreign server, so the database is only reached through the
    stored function rather than from the client. Settle with a deploy.py
    like examples/http that starts the space as foreign=mysql or
    foreign=postgres, serves a resource, and a GET that fills from SQL
    and a second GET that hits the cached key.

178. [Done] Multi-threaded HTTP ingress [30-08-2026] Nr 171 6da0969

179. [Done] HTTP handlers use barch.store for session state [30-08-2026] Nr 173 a537170

180. [Done] HTTP Luau VM pool [30-08-2026] Nr 172 6da0969

181. [Done] HTTP session statistics [30-08-2026] Nr 174 4a1c729



182. [Done] CI killed mid-compile again, and the bare -j behind it [31-08-2026] Nr 175 a30ffaa

183. [Done] Shard .dat files by name in .gitignore [31-08-2026] Nr 176 2b8bce6

184. [Done] A pre-commit hook for force-added shard data [31-08-2026] Nr 177 22189c6

185. [Done] NumKong bf16 on gcc 11, and a container to catch it [31-08-2026] Nr 178 bee9f27

186. [Done] http.request inside stored Luau functions [31-08-2026] Nr 179 f302898

187. Exercise the outbound `http.request` client inside the existing
    multithreaded Crow ingress test, not just on its own. `httptest.py`
    already runs eight threads over /page, /echo and /sess while the same
    threads write over RESP, which mixes the VM pool with `store.locked`
    in a way the isolated fetch test does not. A handler must not fetch
    from its own Crow server there: that takes two pool slots per
    request and deadlocks once the slots run out, so the requests go to
    a separate upstream. Settle with a /fetch resource in that worker
    loop coming back correct every time, and the hazard written down.


187. [Done] Outbound fetches in the concurrent Crow test [31-08-2026] Nr 180 f302898

188. `transport()` with `kind = "resp"`, so a stored function key can
    expose several RESP commands under names of its own choosing, each
    with its own ACL and replication categories:

        return {
            kind = "resp",
            methods = {GETNAME = get_name, SETNAME = set_name},
            categories = {GETNAME = {"read"}, SETNAME = {"write", "data"}},
        }

    Consistent with `kind = "resource"`, and it closes two real gaps.
    Today every stored function is authorized against one fixed
    `function_cats()` whatever it does, so a read-only function needs
    the same rights as one that writes. And the resolve branch in
    `asio_resp_session` never replicates, so a stored function that
    writes is not sent on to destinations the way a builtin `is_write()
    && is_data()` command is.

    Categories are checked against `categories()` and an unknown one
    fails SETF rather than being ignored. Settle with: a key exposing
    two names under different categories, each callable; a user granted
    only one of the categories getting one command and refused the
    other; an invalid category refused at SETF; the write one reaching a
    replication destination and the read one not; and `FUNCTIONS`
    listing the exposed names.


188. [Done] transport() with kind = "resp" [01-09-2026] Nr 181 60cbcfe

189. [Done] The HNSW example on a resp transport() [01-09-2026] Nr 182 60cbcfe

191. [Done] SET vs GET memtier was hybrid still on [02-09-2026] Nr 183 d0a26c5

190. [Done] Low-level buffer access on the shard and in Luau [04-09-2026] Nr 207 ee012e3

192. Optimize SET. First the measurement DONE 183 stopped short of:
    memtier SET over a million keys with `ordered_keys` off and
    `hybrid_keys` off, so the hash path is measured on its own, at 1, 2
    and 4 threads with pipeline 50. Each thread count gets a fresh
    server, because a second run over the same keyspace overwrites
    rather than inserts and that is not the same cost. Settle with the
    three numbers, what they say about how SET scales, and where the
    time goes.

193. [Done] Increment bench too slow for the coverage CI [03-09-2026] Nr 184 f4bdc13

194. The ubuntu24 coverage CI segfaulted in `TestFetchLuau` and 85+ local
    runs at the runner's thread shape would not reproduce it, so there is
    nothing to debug from. Make that job produce a backtrace the next
    time any test faults: core dumps enabled, a core pattern that lands
    somewhere writable, and a step that runs gdb over whatever cores the
    run left. The build is already RelWithDebInfo so the symbols are
    there. Settle with: a run that shows the capture step in place and
    reports no cores on a green run, and a deliberately faulted binary
    proving the backtrace comes out readable.

195. [Done] Thread sanitizer on the fetch and chaos tests [03-09-2026] Nr 185 511cc84

196. [Done] Use-after-free on a session the collector retires [03-09-2026] Nr 186 511cc84

197. [Done] The resp io pool was announced before it was published [03-09-2026] Nr 188 fe5911e

198. [Done] The unlocked-mutex reports are a TSan limitation [03-09-2026] Nr 189 fe5911e

199. [Done] do_read and do_write hold the session again [03-09-2026] Nr 190 fe5911e

201. [Done] Triage of the ART and allocator races [03-09-2026] Nr 191 fe5911e

202. [Done] The const node cache no longer writes shared state [03-09-2026] Nr 192 82e9325

203. [Done] The hash_arena races are INFO again [03-09-2026] Nr 193 82e9325

204. [Done] INFO takes the shard latch [03-09-2026] Nr 194 82e9325

205. [Done] The per-command statistics are atomic now [03-09-2026] Nr 195 82e9325

206. [Done] A short test set that runs under a sanitizer [04-09-2026] Nr 196 82e9325

207. [Done] Per-test directories and ports, and ctest -j [04-09-2026] Nr 197 82e9325

208. [Done] The rest of the ports, and the suite in parallel [04-09-2026] Nr 199 82e9325

209. [Done] Tests make their own directory [04-09-2026] Nr 198 82e9325

210. [Done] ctest -j 2 in CI [04-09-2026] Nr 200 78817c3

211. [Done] The java and lua bindings are optional, and now actually optional [04-09-2026] Nr 201 78817c3

212. [Done] What breaks at SANITIZE_EXITCODE=66 [04-09-2026] Nr 203 52881bc

213. [Done] Four of the families behind exitcode 66 [04-09-2026] Nr 204 52881bc

214. [Done] The short set is clean under TSan, and 66 is on [05-09-2026] Nr 212 31470ca

215. [Done] simdjson takes a luau buffer, and now makes one [04-09-2026] Nr 205 07786c1

216. [Done] The web server takes and gives luau buffers [04-09-2026] Nr 206 64f0474

217. [Done] JSON round-trip, health, and internal counters over Crow [04-09-2026] Nr 208 ee012e3

218. [Done] Space flag vs shard file after load, SET-OK-GET-miss [04-09-2026] Nr 209 ee012e3

219. [Done] HTTP identity so `barch.call` can run under an ACL [04-09-2026] Nr 210 9c603b4

220. A fourth CI job that builds and runs only the TSan short set.
    `.github/workflows/ubuntu24-tsan.yml`: RelWithDebInfo with
    `-DSANITIZE=thread`, build `barch` alone, then
    `BARCH_TEST_SCALE=0.05 ctest -L short` serially, with the exit code left
    at the repo default of 66 so a report fails the job. The recipe is the
    one in `ci/README.md` and it passes locally (DONE 212), so what is not
    settled is runner specific: whether `setarch -R` is allowed on a
    GitHub runner, whether the shadow mapping survives ubuntu-24.04's
    `vm.mmap_rnd_bits`, and how long the job takes. Settle with the first
    push that shows the job green, and record the wall clock time.

221. [Done] ubuntu24-sanitize was the coverage job [05-09-2026] Nr 213 31470ca

222. [Done] Templated HTTP routes, and Crow's uninvited /static [05-09-2026] Nr 214 31470ca

223. [Done] Three TSan reports the CI found and the local runs did not [05-09-2026] Nr 215 dfda7a6

224. [Done] Running the TSan set under CPU pressure [05-09-2026] Nr 216 dfda7a6

225. [Done] The latch TSan could not see [05-09-2026] Nr 219 dfda7a6

226. [Done] A parked client that disconnects is never noticed [05-09-2026] Nr 217 dfda7a6

227. [Done] The chaos thread that had not stopped working [05-09-2026] Nr 220 dfda7a6

228. [Done] The defrag fragmentation read had no latch [05-09-2026] Nr 218 dfda7a6

229. [Done] The bench after the sanitizer work [05-09-2026] Nr 221 198ad57

230. [Done] The same bench at 5% writes [05-09-2026] Nr 222 198ad57

231. [Done] The 20:80 bench on the hash path alone [05-09-2026] Nr 223 198ad57

232. [Done] Six threads was measuring memtier, not barch [05-09-2026] Nr 224 198ad57

233. [Done] HTTP latency, and the 40ms every keep-alive request was paying [05-09-2026] Nr 225 198ad57

234. [Done] Crow patched for TCP_NODELAY [05-09-2026] Nr 232 527bfe8

235. [Done] Serving the file store, in C++ [05-09-2026] Nr 228 198ad57

236. [Done] A file store made of keys, in luau [05-09-2026] Nr 226 198ad57

237. [Done] barchd, barch as a program [05-09-2026] Nr 227 198ad57

238. [Done] LOADKEYS, and deploy.py retired [05-09-2026] Nr 230 527bfe8

239. [Done] An arena's pages can come from a named file [07-09-2026] Nr 255 c5df974

240. [Done] A key space for the boot imports [05-09-2026] Nr 231 527bfe8

241. [Done] Recording a port stopped starting a server [07-09-2026] Nr 254 c5df974

242. [Done] require out of the file store [05-09-2026] Nr 233 527bfe8

243. [Done] Compiled luau is invalidated when its source changes [06-09-2026] Nr 234 527bfe8

244. [Done] HTTP handlers reload too [06-09-2026] Nr 235 527bfe8

245. [Done] Publishing a change is opt in, and per name [06-09-2026] Nr 236 527bfe8

246. [Done] A script can publish what it wrote [07-09-2026] Nr 253 c5df974

247. [Done] require(what, true) [06-09-2026] Nr 237 527bfe8

248. [Done] A version in the file metadata [06-09-2026] Nr 238 527bfe8

249. [Done] A stored function on a schedule [09-09-2026] Nr 265

    Left open from it, and both were named in the original entry as the things to
    settle first: `scan_checkout` still skips the `configuration` folder, so no job
    deploys from a git checkout, and letting `configuration/cron/` through as a merge
    raises the question of how a checkout *deletes* a job it no longer contains. And
    the lease that decides which node runs a job in a replicated set - the first cut
    is node-local because that is the honest small version, not because the question
    is answered. `catchup` and `overlap = "queue"` are parsed and reported but behave
    as `false` and `skip`.

250. [Done] A cron ACL category [06-09-2026] Nr 239 c5df974

251. `"admin"` is not a category. `categories()` (`barch_apis.cpp:43`)
    lists fifteen names and `admin` is not among them - it is a *role* in
    `auth_api.cpp:37`, alongside `all`, `readonly` and `user`. But six
    commands register with it: `LOADFS` and `LOADKEYS` (`fs_api.cpp:547`,
    `:550`), `EXPORT` and `IMPORT` (`export_api.cpp:395`, `:396`), `HTTP`
    (`http_api.cpp:1345`) and `FUNCTIONS` (`function_api.cpp:1716`).

    `set_cats` runs the list through `cats2vec`, which ignores a name it
    does not know (`barch_apis.cpp:64`), so the bit is silently dropped
    and those commands are gated only by their remaining categories. The
    intent was clearly that they need something more than `write` and
    `data`; the effect is that they do not.

    Two ways out and they are not equivalent. Appending `admin` to
    `categories()` makes the six mean what they say - and immediately
    refuses those commands to every existing user who was getting them
    through `+write +data`, which is a rights change on an upgrade and
    cannot be quiet. Dropping the word from the six registrations makes
    the code honest about what it does today and changes nothing at
    runtime. Settle by deciding whether these six should have been
    privileged, and if so, say so in the release notes rather than in a
    surprise.

    Worth checking at the same time whether an unknown name should fail a
    registration outright. A resp `transport()` already refuses one
    (DONE: "a category that does not exist fails the SETF"), on the
    grounds that a name nobody recognises reads as "needs nothing" - which
    is exactly what happened here, in the builtins, where nothing was
    checking.

252. [Done] Git repositories in the configuration space [06-09-2026] Nr 240 c5df974

    Left open from it: rejecting a declared collision at the write rather than
    at the read, which needs a hook on SET into the configuration space -
    settings are ordinary keys and anyone can write one, so today a bad
    setting disables its repository and says why in FUNCTIONS STATUS. And a
    `FUNCTIONS REPOS` listing, if STATUS turns out not to be enough.

253. [Done] A git checkout in the file store, browsed in a browser [06-09-2026] Nr 241 c5df974

    Left open from it: the write half of the file manager REST - create, rename,
    move, copy, delete. The blocker is real rather than effort: the fs layout has
    no directory object, so a folder is implied by the paths under it and a rename
    is a rewrite of every key beneath a prefix. Doing that atomically wants the
    staging `load_fs_directory` already has, which means the operation belongs in
    C++ beside it rather than in a luau handler. A modification time in the
    metadata would go in at the same time, since the widget has a date column and
    nothing to put in it.

254. [Done] A directory interface over RESP [06-09-2026] Nr 245 and 247 c5df974

    `FS` for the file store, `DIR` for a key namespace with the separator as an
    argument. Left over, and not part of this: `git_repos.cpp` still parses
    `git/repositories/<name>/<setting>` by hand, and moving it onto `DIR` needs
    the slash-versus-colon question settled - the reader wants colons so that a
    directory of little files actually deploys, which is TODO 252's unfinished
    half. The original entry follows, for the reasoning.

    A directory interface over RESP. The browser example (DONE 241) was picked
    as a hard problem to see what was missing, and this is what it found.

    There are three ways to spell a path in barch today and no way to walk one.
    A configuration setting is `<space>.<setting>`, dotted. A directory imported
    by LOADKEYS or a checkout is `a:b:file`, colon joined - `key_in` in
    `function_sync.cpp`. The file store is `fs:m:/a/b/file` with real slashes,
    because there a path is content rather than a namespace. And DONE 240 added
    a fourth, `git/repositories/<name>/url`, which is the one that gave the game
    away: it is read by a range scan splitting on `/`, so the directory of little
    files it was supposed to be deployed from would import as
    `git:repositories:<name>:url` and never be seen. The story was file per
    setting; the code only ever accepted SET.

    The deeper miss is that the listing itself does not exist. `fmapi.luau` in
    the example lists a folder by ranging over every descendant key and
    deduplicating the first segment in luau - O(everything below) to show one
    level, written by hand because there was nothing to call. That is the third
    time a directory walk has been written in this codebase: `scan_checkout`,
    `gather`, and now a handler.

    So: a `DIR` family over ordinary keys, with the separator as an argument
    rather than a convention baked in, defaulting to `:` because that is what
    the importer already produces:

        DIR LS    <path> [SEP s] [LIMIT n] [AFTER name]
        DIR COUNT <path> [SEP s]
        DIR RM    <path> [SEP s]
        DIR MV    <from> <to> [SEP s]
        DIR CP    <from> <to> [SEP s]

    `LS` answers one level: each child with its name, whether it is a leaf or has
    children, and a leaf's size. `AFTER` pages it. Nothing else needs inventing -
    GET and SET already work on a leaf, because a leaf is just a key.

    Making the separator an argument is what makes this worth having rather than
    a fourth convention. `DIR LS fs:m:/repo SEP /` lists the file store, which is
    exactly the listing the example hand wrote. `DIR LS git` lists the
    repositories. One implementation, both layouts, and no adapter.

    It can be done in O(children) rather than O(descendants), which is the whole
    point: `LB` already exists (`keys_api.cpp:2366`, an ART lower bound), so a
    listing seeks to the prefix, takes the first key, derives the child, and then
    seeks past that child's whole subtree instead of reading it. It needs an
    ordered space - a hash routed one cannot range at all - and should say so
    rather than quietly returning nothing.

    What it deliberately is not: there is no directory object, so an empty
    directory cannot exist and `DIR RM` of a leaf and of a node are the same
    operation. No metadata, no times - those belong to the fs store, which has
    them.

    `MV`, `CP` and `RM` are the half that needs care rather than typing, and they
    are the same problem TODO 253 parked: a subtree spans shards, so atomicity
    wants the staging `load_fs_directory` already has rather than a loop. Settle
    that before writing them; `LS` and `COUNT` are read only and can land first.

    Doing this also settles the naming for what has not been built yet - the cron
    layout in TODO 249 is written with slashes on the same wrong assumption, and
    should be `cron:jobs:<name>` and `cron:conf:workers` so a directory of files
    deploys as one.

255. [Done] barch::staged, and three rollbacks deleted [06-09-2026] Nr 242 c5df974

256. A path based file API, and the layout to go under it. The design is in the
    session that produced DONE 241 and 242; this is the entry it is being built
    against.

    The layout changes from two key classes to three, so that a file's data is
    keyed by an id rather than by its path:

        fs:n:<path>      name  -> {id, size, type, version}   the directory entry
        fs:n:<path>/     a directory: {dir:true}, no id
        fs:i:<id>        inode -> {size, chunk, chunks, type, version}
        fs:c:<id>:<n>    one chunk, id and n both fixed width hex

    Three things that buys. A read stops rebuilding a key that carries the whole
    path, so a file with a 120 byte path stops paying for it on every chunk. The
    `|` in today's `fs:d:<path>|<n>` stops being a reserved character nothing
    enforces - no part of a chunk key comes from user text any more, so a file
    called `a|00000000` cannot reach another file's chunks. And a rename becomes
    a rewrite of name records only: moving a 1GB directory writes a few hundred
    bytes and touches no inode and no chunk, which is most of what the file
    manager's write half was blocked on.

    The cost, and the one invariant to keep: a listing would otherwise need an
    inode read per entry to show a size, so the name record carries `size`,
    `type` and `version` as well. The inode is the truth and the name record is
    a hint refreshed on every commit.

    The interface over it is `barch::fs` - `normalise`, `stat`, `read`, `write`,
    `mkdir`, `remove`, `list`, and a `file` handle that holds an id rather than a
    path so `open_id` never walks one. One shot calls are the handle underneath.

    Steps, each landing on its own with the suite as the check:

      0. [Done] `barch::staged` - Nr 242.
      1. [Done] the id allocator, `src/ids.h` - blocks, and the invalidation any
         clear of a space needs.
      2. [Done] `src/fs.h` over the new layout, and the importers onto it.
      3. [Done] `handle_file` onto it, the second metadata parser deleted.
         Landed with 2: the layout changed, and with no dual format reader every
         reader had to move at once. Nr 243.
      4. [Done] Directory markers, mkdir and rmdir - Nr 244.
      5. [Done] `barch.fs.*` in luau and the RESP `FS` family - Nr 243 and 245.
      6. [Done] The file manager write half - Nr 246.

    The old layout is incompatible in both directions and no dual format reader
    should be attempted: getting that subtly wrong serves half a file. A
    `fs:layout` marker is written by the new code, and a store holding `fs:m:`
    keys without one is refused with a message saying to re-import. Every store
    that exists was made by LOADFS and can be remade by re-running it.

257. [Done] HTTP STOP left the port open [06-09-2026] Nr 248 c5df974

258. [Done] A shop example [07-09-2026] Nr 249 c5df974

    The original entry follows, for what the data is.

    A shop example: `examples/shop`. The amazon-products.csv in
    `examples/shopping` as a storefront - a grid, a product page, a basket and a
    checkout - with the catalog as files in an fs tree keyed by category, and the
    product images cached on demand from `m.media-amazon.com` rather than shipped.

    It is there to put the pieces together on something that looks like a real
    site: fs directories as the category tree, `barch.fs` from luau, a files
    route for the static app, resource routes for the API, and a second key space
    holding images that fills itself from the network as they are asked for.

    The data is 1000 products, 55 columns, of which 14 are always filled and three
    are always empty. `categories` is a clean JSON array 2 to 9 deep, which is the
    category tree. `image_url` is filled on 995 rows and the images are small -
    WebP at 4 to 20KB, because the URL carries Amazon's size suffix - so the whole
    image set is about 10MB rather than the 800MB the Myntra file would have been.
    `final_price` is a quoted string, `initial_price` is the literal text `null` on
    186 rows, and `domain` disagrees with itself (`https://www.amazon.com/` on 793
    rows, `www.amazon.com` on 174), with 31 rows on .in and 2 on .co.uk, so prices
    are not comparable across the file.

259. [Done] A script can ask a foreign space to fill [07-09-2026] Nr 252 c5df974

260. [Done] A range reaches both key regions [07-09-2026] Nr 250 c5df974

261. [Done] barch.call returns the value, not the framing [07-09-2026] Nr 251 c5df974

262. [Done] An arena maps its pages back instead of loading them [07-09-2026] Nr 256 c5df974

263. [Done] A file source: a space that fetches a file it does not have [07-09-2026] Nr 257 c5df974

    All three parts are done: the source itself Nr 257, listing Nr 258, eviction
    Nr 259.

264. [Done] Half in memory: leaves from a file, the tree in RAM [08-09-2026] Nr 260 c5df974

265. Two tiers rather than two arenas. `arena_map` (DONE 260) splits by *what a
    page holds* - the tree stays in memory, the leaves go to a file - and the
    split is fixed for the life of the space. What it cannot do is put the hot
    leaves in memory and the cold ones on disk, which is what an archive with a
    working set actually wants: DONE 261 measured 4.6M reads a second when the
    leaves are cached and 27,770 when they are not, and a real workload sits
    between those and would like to choose where.

    The kernel already does a version of this - a mapped page that is read often
    stays in cache - and the numbers say it does it well: 0.74 major faults per
    read for a uniformly random access pattern over five times the memory is
    about what a perfect cache would manage. So the question is not whether to
    reimplement it but whether barch knows anything the kernel does not.

    It does know two things. Which pages hold leaves that a query is about to
    want, because it walked the tree to get there - that is a readahead hint,
    `madvise(WILLNEED)`, and it is cheap to try. And which spaces matter, because
    a space is a unit of configuration and the kernel has no idea that one of
    them is an archive and another is a session store; `arena_dir` per space
    rather than per server would let the archive spill and the session store stay.

    Settle by measuring whether a hint before a leaf read moves the 27,770 at
    all. If it does not, the honest answer is that the kernel's cache is the
    second tier and barch should say so rather than build another one.

266. [Done] Random reads when the leaves do not fit [08-09-2026] Nr 261 c8fe198

267. [Done] Random writes when the leaves do not fit [08-09-2026] Nr 262 c8fe198

268. [Done] arena_dir and arena_map per space [08-09-2026] Nr 263 c8fe198

269. [Done] What a 4 GB machine looks like [08-09-2026] Nr 264 c8fe198

270. The curve, not three points. DONE 264 measured 4 GiB, 2 GiB and "the whole
    box", which is three scattered points with the rest of the machine moving
    underneath them, and it cannot show where the fall-off starts. What is wanted is
    reads/sec and major faults per read against the cap, swept over one fixed
    dataset in one process - `systemctl set-property MemoryMax` on a live scope, so
    nothing but the budget changes between points. The expectation to check is
    whether the fall-off is a knee or a cliff: throughput is roughly
    1/(miss rate x device time), so faults per read should be near linear in how much
    of the dataset does not fit while ops/sec is its reciprocal, which would make the
    cliff arithmetic rather than a property of barch. Settle by sweeping 16G down to
    1G over the 5.8 GB set and plotting both.

271. [Done] Cron on the RESP server's io_contexts [10-09-2026] Nr 266 6a8cbe0

272. [Done] The shop's accounts and ratings, in the spaces that hold them [11-09-2026] Nr 267 ba62a22

273. [Done] A space handle went stale when the next space was opened [11-09-2026] Nr 268 ba62a22

274. [Done] The shop's shards, out of the example directory [11-09-2026] Nr 269 ba62a22

275. [Done] All three spaces in the shop README's "What is where" [11-09-2026] Nr 270 ba62a22

276. [Done] `require`'s argument, in the docs [11-09-2026] Nr 271 ba62a22

277. [Done] The shop, restyled off the docs [11-09-2026] Nr 272 ba62a22

278. [Done] The shop's category bar collapsed when the results were short [11-09-2026] Nr 273 ba62a22

279. [Done] `LOADFS` is additive, and now the docs say so [11-09-2026] Nr 275 ba62a22

280. [Done] A stale sub-category name in the shop's heading [11-09-2026] Nr 274 ba62a22

281. [Done] 992 products, when there are 7,344 [11-09-2026] Nr 276 ba62a22

282. [Done] Folded into 279 - the additive rule is stated in Named Key Spaces [11-09-2026] Nr 275 ba62a22

283. [Done] The file store, in the command index [11-09-2026] Nr 277 ba62a22

284. Sixteen registered commands are still undocumented. With the file store family
    in (TODO 283) the index covers 166 of the 182 names `src/*.cpp` registers. The
    rest: `SETF`, `GETF`, `REMF`, `KEYSF`, `CALLF` and `FUNCTIONS`, which is the
    whole stored-function surface and the one the Luau reference talks about
    without ever giving its commands; `HTTP`, which starts and stops the servers
    every example in `examples/` uses; `DIR`, the composite-key walk the shop's
    ratings list is built on; `FOREIGN` and `FOREIGN_MISS`; and five ordered-set
    commands - `BZPOPMIN`, `BZPOPMAX`, `ZLEXCOUNT`, `ZRANGESTORE`,
    `ZREMRANGEBYRANK`, `ZREVRANK` - that are plain omissions from a family that is
    otherwise complete. The page opens by saying it lists "every command the RESP
    interface accepts", which is the part that needs settling either way. The
    count in the chips has to move with it; it was wrong by three before this and
    the ACL category count was wrong by two.

285. [Done] The category list threw away your place [11-09-2026] Nr 278 ba62a22

286. [Done] Checkout, in three steps [11-09-2026] Nr 279 ba62a22

287. [Done] South African places, in one key space [11-09-2026] Nr 280 ba62a22

288. [Done] An account screen, and orders out of the catalog's space [11-09-2026] Nr 281 ba62a22

289. [Done] Folded into 288 - orders now live in `orders` with their code [11-09-2026] Nr 281 ba62a22

290. [Done] The street line, written the way people write it [11-09-2026] Nr 282 ba62a22

291. [Done] The apt and street inputs, on one line [11-09-2026] Nr 283 ba62a22

292. [Done] A key space viewer [11-09-2026] Nr 284 ba62a22

293. [Done] The integer reply, in the docs rather than in the code [11-09-2026] Nr 288 ba62a22

294. [Done] A range bound is held to the same rule as a key [11-09-2026] Nr 287 ba62a22

295. [Done] The port literals out of routetest.py [11-09-2026] Nr 286 ba62a22

296. [Done] The port literals out of pulltest.py [11-09-2026] Nr 289 ba62a22

297. [Done] `barch.pull` implemented, and the two pull tests registered [11-09-2026] Nr 291 ba62a22
298. [Done] The port literals out of pulldebug.py [11-09-2026] Nr 290 ba62a22

299. What `pull` and `publish` are supposed to be. Not urgent - a note to come
    back to rather than a plan.

    `PULL host port` works now (DONE 291) but it is a proxy, not a transfer: it
    registers a route per shard, and a route forwards the data command to the
    other node and hands back the reply. Nothing is copied and nothing is held
    locally - `barch.size()` does not move, which is what the two pull tests
    assert. That may be all it was ever meant to be. Four things say it might not
    be, and they are what to weigh up before changing anything:

    - **The declaration promises more than the route table does.** `pull` in
      `abstract_shard.h` says "keys can also be retrieved asynchronously becoming
      available later but at greater throughput". Becoming available later is
      caching or prefetch, and neither exists - every routed read is a
      synchronous round trip, every time. Either the comment is the spec and this
      is a third of it, or the comment is older than the design and should go.

    - **`publish` is an empty stub.** `barch::shard::publish` is `return true;`
      with no body, so `PUBLISH`/`B.PUBLISH` does nothing at all. It is the half
      that looks like it was meant to push contents somewhere, and it is the half
      a real transfer would need. Nothing asserts on it today, which is why it has
      been quiet.

    - **The route table is global, not per key space.** `get_routes()` is a
      function-local static indexed by shard number only. `ADDROUTE` validates
      the index against `call.kspace()->get_shard_count()`, which reads as though
      it were per space, but the table it writes is not. With one space that is
      invisible; the shop has five, so a route set while one space is selected
      silently applies to that shard number in all of them.

    - **A dead route drops silently.** On a network error `call_route` sets
      `routes[shard] = nullptr` and stops trying, so a node that goes away turns
      into local misses rather than errors. There is a `TODO: should we` in the
      code at that spot already.

    The question to settle first is which of the two pull is: reading another
    node's keys from here, or fetching its contents into here. Everything else
    follows from that, including whether "pull" is the right name for what it does
    now. A transfer would need a completion point and an answer for keys written
    locally while it runs, neither of which the route mechanism has any notion of.

300. [Done] Per key space compression, deliberate and in the maintenance thread [13-09-2026] Nr 301 abb345b

301. A socket client for Luau. Raw TCP from a stored function, the way
    `http.request` is HTTP and `sql.query` is a database.

    **The parking machinery already exists and is the hard part.**
    `fetch_luau.cpp` shows the shape: `park_call(L)` then `lua_yield`, and the
    completion pushes the return values - the pool thread is free while the call
    is out. It also shows the case that cannot yield: inside a Crow handler the
    coroutine holds a VM slot out of the space's pool, so it blocks the thread
    instead and the pool size is what bounds the damage. A socket client would
    inherit both paths and both explanations.

    **The sandbox argument is weaker than it looks.** `open_safe` opens no `os`,
    no `io` and no `debug`, and the examples lean on that - no clock, no files,
    no way out. But there is already a way out: `http.request` will connect
    anywhere, and there is no allowlist anywhere in the tree for it. So a socket
    client widens the shape of what a script can talk to, not the fact that it
    can talk. Worth deciding whether *both* should be gated rather than treating
    the new one as the dangerous one.

    What to settle. Whether a connection may outlive one call - a pooled socket
    needs an owner and a cleanup path, which is what the VM pool and the space
    handle map already had to grow. Which ACL category it answers to, since
    `function` is what lets a script run at all and this is a different kind of
    reach. Whether it is refused inside `barch.store.locked`, where `barch.call`
    and `sql.query` are already refused because a remote that takes its time
    would hold a shard lock for as long as it takes - that rule applies here
    unchanged and is the easiest part to get right by copying it. And whether a
    read timeout is required rather than optional, given the answer to the last
    one is that there is no safe unbounded wait anywhere in here.

302. [Done] A stored file is never half evicted [12-09-2026] Nr 294 2a2ce48

303. [Done] `allkeys-random` was enabled by asking for `volatile-random` [12-09-2026] Nr 292 2a2ce48

304. [Done] An `outbound` ACL category for `http.request` [12-09-2026] Nr 293 2a2ce48

305. [Done] The leaf LRU bit was never set, so LRU eviction was not LRU [12-09-2026] Nr 295 2a2ce48

306. What DONE 295 turned on, and has not paid for. Fixing the LRU bit made the
    read path a writer, which is what a true LRU costs and what `fs.h:145`
    already says. Five things followed that were dead code while the flag was
    stuck false. Four are done - the flags race (DONE 296), lookups stamping the
    candidates they compared (DONE 297), scans stamping everything they walked
    (DONE 298), and the CoW worry in item 2, which turned out to be unfounded.
    What is left is the measurement in item 3, and the first of the three
    options in item 5, which was looked at and deliberately parked.

    1. [Done] The flags byte race. Confirmed under TSan, then fixed by making
       `leaf::flags` a `std::atomic<flags_t>` with relaxed `fetch_or` on the
       stamp - 39 data races before, 0 after, reads unchanged in the generated
       code. Written up as DONE 296 on [12-09-2026].

       Two things about reproducing it, kept because they cost time. The probe
       has to go through the RESP server: `KeyValue::get` serialises on its own
       mutex (`swig_api.h:288`), so python threads through swig never overlap
       inside the store. And it has to bind its own port and fail if it cannot -
       the first run silently talked to a stale `barchd` left by another session
       and reported a clean zero. Mechanically, `python3` loading a TSan
       `_barch.so` needs `LD_PRELOAD=libtsan.so.2` or it dies on static TLS
       allocation, and `setarch -R` or it dies on an unexpected memory mapping.

    2. [Done - the premise was wrong] **CoW page first touch on a read.** The
       worry was that the stamp makes a GET inside a transaction copy a page it
       used to only read. It does not, because a read was already copying it.

       Under a transaction `cow` is non-null, and
       `arena::get_page_data(logical_address, bool)` (`hash_arena.h:746`) then
       routes *every* access through `get_cow_page` - which copies the page and
       marks it modified on first touch - without ever reading its `bool`
       argument, which is unnamed. Both `logical_allocator::get_page_data`
       overloads pass `true` regardless, so `read<T>` and `modify<T>` are the
       same call underneath. There is no path by which a read avoids the copy,
       with or without the stamp.

       The scope is also narrower than this item assumed. `BEGIN`, `COMMIT` and
       `ROLLBACK` are registered only with the valkey module (`NAME(BEGIN)`,
       `keyspace_api.cpp:677`) and are not in the RESP function map, so they
       cannot be reached over barch's own server at all. The other transaction
       is `staged.cpp`, and only when the space has exactly one shard.

       Honest about the evidence: the code above is conclusive, the measurement
       is not. A counter on `get_cow_page`'s first touch recorded zero across
       200 key writes and 200 reads, and zero again across an `FS SET` on a
       single shard space - so no positive control was ever constructed. "Could
       not reach the path" is weaker than "reached it and the counts matched",
       and if this is ever reopened that is the gap to close first.

    3. **The read path cost in general.** Still unmeasured, and neither DONE 296
       nor 297 changed that. The switch from `read<leaf>` to `modify<leaf>` is
       not the cost - both end at `get_page_data` with modify true and the arena
       ignores the argument - the store to the flags byte is, and it is now a
       `lock orb` rather than an `orb`. The in-process python benchmark cannot
       see it: ~1900 ns/get is swig and interpreter overhead and the difference
       between policy on and off came out inside the noise. A real number wants
       memtier, which is what TODO 192 is already asking for.

       The part of this that *was* about correctness rather than cost - a lookup
       stamping every candidate it compared, not just the key it found - is
       done, as DONE 297. Stamps per GET went from 6.00 on a hit and 4.00 on a
       miss to 3.00 and 0.00.

    4. [Done] Scans stamping everything they walk. Settled the other way: a key
       is marked recently used when someone looks that key up, and never
       otherwise. `range` went from 100,000 stamps over 20,000 keys to zero, and
       a `KEYS *` no longer marks a whole space as hot. DONE 298 on
       [12-09-2026].

    5. [Mostly done - see DONE 299] **The stamp races the bulk page readers, and
       the atomic did not fix it.**
       Found by re-running TSan after DONE 298 with a probe that scans as well
       as reads - six clients GETting one key while two run `KEYS`, two run
       `SCAN` and two run `RANGE` over the space, 15 seconds:

           allkeys-lru     5 data races   348 unlock-of-unlocked-mutex
           eviction none   0 data races   348 unlock-of-unlocked-mutex

       The GET-only probe that found the original 39 is clean now, so DONE 296
       did what it claimed. These five are a different shape and the atomic
       cannot reach them: the other side is not a flags access at all, it is a
       page sized copy of raw bytes.

           3x  shard::page (`shard.cpp:381`), the page copy SCAN does, against
               set_lru from a GET
           2x  shard::glob (`shard.cpp:1299`), the memcpy KEYS does, same other
               side

       `page()` and `glob()` take a shared latch and so does GET, so they run
       together by design - and the stamp is still the only write that happens
       under a shared latch. That is the same root cause as DONE 296, with a
       different victim.

       Benign in effect, and worth writing down *why* rather than leaving it as
       a feeling, because the reasoning is what a suppression would rest on:

       - The write cannot tear. It is `lock orb` on one byte - a single
         indivisible store - so the copy reads that byte as either the old value
         or the new one, never something in between. The static_assert on
         `is_always_lock_free` next to `make_size` is what keeps that true on
         any target.
       - Only one bit can differ between those two values. `set_lru` ORs in
         `leaf_lru_flag` and touches nothing else, so `deleted()`, `expired()`,
         `is_compressed()` and - the one that would actually matter -
         `large()` read identically either way. `large()` decides how
         `key_len()` is interpreted, so a wrong answer there would walk the page
         walker off the end; it cannot get one.
       - Nothing that consumes a copied page reads the LRU bit. `scan_page` and
         glob's `on_page` read keys, values and the other flags.
       - And the stamp really is the only flag mutation taken under a shared
         latch. Every other one - `set_tomb`, `set_compressed`, `set_volatile`,
         `set_hashed`, `set_deleted`, and `unset_lru` in the sweep - is on a
         write path holding the unique latch, so none of them can overlap a page
         copy at all. Checked, not assumed.

       So what is left is the formal UB on the non-atomic read side and TSan
       reporting it, which is enough to keep TODO 220's job red but is not a
       correctness problem on any machine this runs on.

       The better reason to change it is not the race at all. `lock orb` on
       every read of a hot key drags that cache line into Modified state on the
       reading core each time, so eight threads reading one key ping-pong one
       line between eight cores, once per read. Loading before storing - option
       two below - turns the steady state into a shared read that does not move
       the line, with a short flurry after each sweep clears the bit. That is a
       scalability fix with a race window shrink as a side effect, rather than
       the other way round.

       Three ways out. The second and third are done; the first is the real fix
       and is still open:

       - Stop writing under a shared latch. Park the address in a small per
         thread buffer on a read and drain it under the shard's write latch, in
         maintenance. Kills this whole class, and takes the `lock orb` off the
         read path entirely. Costs a buffer and a drain, and the clock gets
         slightly staler.
       - [Done] Load before storing: only `fetch_or` when the bit is actually
         clear. `leaf::set_lru` does this now. The common path compiles to
         `movzbl` + `testb` + a branch, so a hot key costs a plain load and the
         cache line stops moving; a real store happens once after each sweep
         clears the bit. Three TSan runs since - 5k keys for 15s, and 20k for
         25s twice - have not reproduced the race at all, against five reports
         in one run before it.
       - [Done] A suppression naming the two functions, in `ci/tsan.supp` with
         the reasoning above written out. Precaution rather than routine noise
         now: the window still exists in principle - a key read for the first
         time after a sweep clears its bit, while a page copy is in flight -
         and a job that goes red once a fortnight is worse than a reasoned
         suppression.

    None of it is a reason to undo DONE 295: the alternative is an eviction
    policy that says LRU and evicts at random. It is the bill for having one.

307. [Done] The LRU bit is a read bit again: no stamp on creation [12-09-2026] Nr 300 2a2ce48

308. [Done] A leaf shrinks in place instead of being reallocated [13-09-2026] Nr 302 abb345b

309. Check whether compression fragmentation can be improved. A reminder rather
    than a plan, carried out of DONE 301 and 302.

    Compression costs defrag passes - 1,672 with it off against about 65,000
    with it on, on a workload rewriting 20% of keys a round. DONE 302 established
    that this is not waste to be removed: `run_defrag` fires on
    `emancipated.get_added() / allocated`, and compressing moves bytes from the
    denominator to the numerator by definition, so the passes are how the freed
    bytes become whole pages again. Shrinking in place rather than reallocating
    did not change the count, and neither did the two other explanations tried.

    So the question is not "why so much defrag" but whether the freed bytes could
    be reused without waiting for a pass. The lever is `free_list::get`
    (`logical_allocator.h`), which is exact size binned: a 130 byte tail can only
    ever be handed to a request for exactly 130 bytes, and otherwise sits until
    defrag compacts it. Splitting a larger free block to satisfy a smaller
    request, and coalescing neighbours, would let a compression saving be reused
    where it was made. That is a real allocator change and would want its own
    entry, careful thought about the exact size invariant that keeps page walking
    aligned - a block handed out has to be filled by a leaf whose `next_leaf()`
    is exactly its size - and measurement against the numbers above.

    Worth a look when the defrag load actually shows up as a problem. It has not
    yet: the 22% memory saving is realised, the throughput cost is about 7%, and
    nothing is failing. This is here so the question is not lost, not because it
    is urgent.

310. The tests that spawn a valkey-server wait one second and hope. Reported
    from CI: the pull tests failed on one instance and not the others, looking
    like a timeout, with a valkey-server that "did not start".

    `pulltest.py:53`, `pulldebug.py:48` and `routetest.py:44` all do the same
    thing - `subprocess.Popen` the server, `time.sleep(1)`, then `Popen` a
    `valkey-cli --eval` that sets the data everything afterwards depends on.
    Neither the wait nor the cli is checked: the sleep is a fixed guess, and the
    cli's return code is never read.

    **Reproduced.** A readiness probe that starts the server exactly as the
    tests do and polls until it answers PING:

        idle                    ready after 0.04s
        16 busy loops on cpu0   ready after 0.50s
        64 busy loops           ready after 2.01s
        128 busy loops          ready after 4.01s

    Past one second the cli runs against nothing. Timing the same sequence the
    test uses and reading the return code the test throws away:

        idle          cli_rc=0  out='3'   - the lua ran, three keys set
        96 burners    cli_rc=1  'Could not connect to Valkey at 127.0.0.1:20696:
                                 Connection refused'

    So on a loaded runner the source keys are never created, and every assertion
    after that fails for a reason that has nothing to do with what the test is
    about. The 25x headroom on an idle box is why it passes everywhere else.

    **Why it hides locally.** These tests do not call `scale.workdir()`, so they
    run in a directory that already holds the shards from the last run. The
    source keys are still there from before, the assertions pass, and the failed
    cli goes unnoticed - which is exactly what happened here: both the idle and
    the loaded run of `pulltest.py` exited 0 while the loaded one had not run the
    lua at all. On a fresh CI checkout there is nothing to fall back on.

    **Fixed.** `scale.wait_for_port` polls until something answers, watching the
    Popen so a server that dies says so immediately rather than after the
    timeout, and `scale.run_checked` runs the cli and raises with its output when
    it fails. All three tests use both. Where the server cannot come up at all -
    port already taken - the message is now

        RuntimeError: the barch the module started exited with 1 before it
        accepted a connection on 127.0.0.1:20881

    rather than an assertion about a missing key three steps later.

    Under the 96 busy loops that made the cli fail before, all three now pass.
    They are also much faster, because the fixed sleeps are gone: TestBarchPull
    2.20s to 0.30s, TestBarchPullSource 11.14s to 0.37s - the second was
    sleeping ten seconds for something that takes a fraction of one.

    Two things to know if this is revisited. `routetest.py`, `pulltest.py` and
    `pulldebug.py` all killed a `cliProcess` at the end that no longer exists
    now the cli is run to completion - `routetest.py` failed on exactly that
    after the first edit, with the test body having passed. And these tests
    still do not call `scale.workdir()`, which is why a failed cli was invisible
    locally; that is worth doing but is a change to where they keep their data
    and was left alone here.

    Related but different: TODO 39 is about these same three tests *leaking* a
    server when they fail. Still live - there is a `valkey-server` on this
    machine that has been up for a day and twenty hours holding port 7911.

311. A Luau interface for libvips, with JPEG XL. Parked before any code was
    written - this is what the groundwork turned up, so the next attempt does
    not start from nothing.

    **The shape it would take.** `src/foreign/vips_luau.cpp` with a
    `luaopen_vips(lua_State*)` called from `open_safe` in `luau_driver.cpp`,
    beside `luaopen_simdjson`, `luaopen_nk`, `luaopen_crowhttp` and
    `luaopen_fetch`. Optional the way MySQL and Postgres are - `find_package`
    into `BARCH_HAS_VIPS`, an `#ifdef` guard in the source and a no-op
    `luaopen_vips` when it is off, which is exactly what `simdjson_luau.cpp`
    does for `BARCH_HAS_LUAU`.

    **Building it from source with meson fits the existing pattern.** OpenSSL
    and liburing are already done this way: `FetchContent_Declare` for the
    tarball, then `execute_process` to configure and make, then point at the
    static archive - `set(OPENSSL_LIB_PATH ${openssl_SOURCE_DIR}/libssl.a ...)`.
    Nothing is installed system wide and no sudo is involved, and the same shape
    takes `meson setup` and `meson compile`.

    **The trap, and it is the whole point of the entry.** libvips options are
    meson *features* defaulting to `auto` - `jpeg-xl` at `meson_options.txt:120`,
    and 37 others. Auto means use it if found and skip it silently if not. On
    this machine:

        glib-2.0 2.80.0, gobject-2.0, gio-2.0, expat 2.6.1   present (mandatory)
        libjxl, libturbojpeg, libpng, libwebp                MISSING

    so `meson setup` succeeds, `meson compile` succeeds, and the result cannot
    read or write a JPEG XL - or a JPEG, PNG or WebP. It shows up at runtime as
    a missing loader. Pass `-Djpeg-xl=enabled` rather than leaving it auto, so
    configure fails loudly instead, and the same for any other codec that is
    actually required.

    **Three more things that were checked.**

    - `meson` and `ninja` are on neither PATH nor as a python module, and meson
      needs ninja. Both are pip installable, but the project's venv is built by
      a test fixture long after configure time, so where meson comes from is a
      decision rather than a detail.
    - "static" is narrower than it sounds. `--default-library=static` gives a
      `libvips.a` that still links glib, gobject, gio and expat, which are shared
      here. A static libvips against a dynamic glib stack is what comes out
      unless someone goes a lot further.
    - The distro package is a shortcut worth remembering: Ubuntu noble's
      `libvips42t64` depends on `libjxl0.7`, `libheif1` and `libwebp7`, so
      `apt install libvips-dev` gives 8.15.1 with JPEG XL already on. That is the
      cheapest way to get something working to develop the Luau binding against,
      even if the shipped build is not what ends up in CI.

    **What to settle when it is picked up.** Whether images come in and out as
    buffers only - which keeps the property `open_safe` states out loud, that the
    compute libraries it opens have "no files, no clock, no network" - or whether
    a stored function gets to name a path, which is a hole in that sandbox rather
    than an API convenience. And whether a resize runs inline on the pool thread
    or parks the way `fetch_luau.cpp` does for I/O, since a large image is
    seconds of CPU, not microseconds.

312. [Done] `shard::dependencies` published without a lock, read by maintenance [13-09-2026] Nr 303 baf3474

313. [Done] `KSPACE RELEASE` validated the wrong names [13-09-2026] Nr 304 baf3474

314. [Done] Shard count recorded, checked on load, configurable, 7 in the shop [14-09-2026] Nr 305 c908ca1

315. barchd died during the shop's geo load, once, and has not been reproduced.
    Not much to go on, which is why this is written down rather than guessed at.

    **What happened.** A fresh shop at 7 shards, catalog loaded by `setup.sh`,
    then `geo.py --port 14000` to pull the address data. Divisions went in - the
    space reached 12,143 keys - and the process died during `load_roads`, the
    bigger half. `geo.py` then failed with `ConnectionRefusedError` because
    there was nothing listening. At the same time the shop was being used from a
    browser: product searches through `/api/index` and a registration through
    `/api/register`.

    **The one clue.** The log's last line was

        Unexpected error 9 on netlink descriptor 81.

    and nothing else - no barch error, no `barchd saving`, no `barchd stopped`.
    That string is glibc's, from `check_native` in
    `sysdeps/unix/sysv/linux/check_native.c`, which `getaddrinfo` uses to ask the
    kernel which interface addresses exist. Error 9 is EBADF: the netlink socket
    it was using had been closed underneath it. That is the shape of an fd closed
    by one thread while another is in `getaddrinfo` - a double close, or an fd
    reused after close - rather than anything about address data.

    Which fits where it happened: the shop resolves a hostname on every image
    fetch, `http.request(url)` in `imgsource.luau`, so a browse is a stream of
    concurrent `getaddrinfo` calls beside everything else.

    **What it cost.** The process went without saving, so the catalog `setup.sh`
    had loaded was gone and had to be reloaded. Anything since the last save goes
    with it - worth knowing before trusting a long unsaved session.

    **Not reproduced, and these were tried.**

      - `geo.py` alone, twice: 88,004 keys in 359s, exit 0, server fine.
      - `geo.py` with load beside it: four threads on `/api/index`, two on
        `/api/places` for both `street` and `sub`, one pulling random images, and
        a `POST /api/register` part way through, for seven minutes. geo.py exit 0,
        server alive, RSS 139 to 148 MB, no failed requests.

      - page bursts: 85 of them, each requesting the html, a search, the
        categories and 24 images all at once - about 2,000 image requests. This
        was built specifically to close the "curl one at a time is not a browser"
        gap. Survived, RSS 107 to 236 MB.
      - those bursts with `geo.py` writing underneath at the same time.
        Survived, geo.py exit 0, RSS 236 to 344 MB.
      - **a real browser**, driven by hand: searching continuously with different
        prefixes while the import ran. Did not crash. Reported as "just a little
        slow during the import", which is the write load competing with reads and
        is expected, "just loaded more images".

      - **a real browser session, recorded and replayed** - DONE 309. 292 requests
        over 100 seconds, 279 of them images, 226 of 291 arriving within 5ms of
        the one before, which is the browser parallelism no script reproduced.
        Replayed at recorded speed and three times at five times speed with 60%
        jitter: 294 of 294 every time, server alive after all four. So the exact
        traffic shape that was running when it died now runs on demand, and it
        still does not crash.

    So it is a one-off that nothing has reproduced, including the browser that was
    the last plausible difference - and now including a recording of one, replayed
    four times. Left open rather than closed because the
    netlink line is a real signature and worth recognising if it happens again -
    but nobody should go hunting it on this evidence alone.

    The one thing the reproduction attempts did show is unrelated and already
    known: the image cache grows without limit. Those runs plus the browsing took
    the space from 22,101 keys and 8.3 MB of data to 45,238 keys and 183.7 MB,
    with 4,546 images cached, exactly as `fs_cache_bytes` being unset predicts.
    See the note about it in the shop's README.

    **The evidence was destroyed, which is the annoying part.** `startshop.sh`
    redirects with `>` and truncated `data/barchd.log` on the next start, so the
    netlink line is quoted above from having read it and nowhere else. Anything
    looking at this again should copy the log aside first, and append rather than
    truncate.

    What would settle it. Run the same shop under ASan - a double close or a use
    after free on an fd is what it catches best - with a browser driving it
    rather than curl, while geo.py writes. Failing that, `strace -f -e
    trace=close,socket` on the resolver threads would name the thread that closes
    an fd another is still using.

316. [Done] Record incoming traffic into a key space and replay it [14-09-2026] Nr 306 c908ca1

317. [Done] Capture traffic to a file instead of into a key space [14-09-2026] Nr 307 c908ca1

318. [Done] A traffic file per thread, to avoid a shared lock [14-09-2026] Nr 308 c908ca1

319. [Done] Record the shop over HTTP, and replay it [14-09-2026] Nr 309 c908ca1

320. The `users` space is not there after a restart until something names it.

    Found while doing 319. A restarted shop answers `POST /api/register` with

        500  shop:35: FUNCTION no key space called users

    and keeps doing it. The data is on disk - `leaves_users_0.dat` and the rest -
    and `users:DBSIZE` says 12, but only once something has asked for the space by
    name. Asking for it is what builds it, and nothing in the request path does:
    the handler reaches it through `require("users:/modules/accounts.luau")`,
    which resolves a function in a space rather than asking for the space.

    So the shop is quietly half broken after every restart until someone touches
    `users`, which nobody would think to do.

    What is not yet known is which of the two it is: a space that exists on disk
    should perhaps be loaded at startup rather than on demand, or the `space:/path`
    require should build the space the way `get_keyspace` does. The first is a
    bigger decision - it means a startup cost proportional to what is on disk -
    and the second might be a one line fix in the require path.

    What would settle it. Restart the shop, confirm the 500, then try the require
    path: if `require("users:/modules/accounts.luau")` goes through something that
    could call `get_keyspace` and does not, that is the fix and the startup
    question can stay closed.

321. [Done] A recording keeps the headers it is told to [15-09-2026] Nr 318 5487c4f

322. [Done] A directory listing walked the subtrees it stepped over [14-09-2026] Nr 310 c908ca1

323. [Done] `RANGE` with a limit silently dropped keys [14-09-2026] Nr 311 c908ca1

324. [Done] A node prefix was only compared as far as it was stored [14-09-2026] Nr 312 c908ca1

325. [Done] TSan over the day's changes, and a probe in the short set [14-09-2026] Nr 313 c908ca1

326. `CONFIG SET` refused everything in one process, once, and will not come back.

    Seen while writing the TSan probe for 325: in a sanitizer build, a probe's
    first `config_set("traffic_file", ...)` straight after `barch.start()` was
    answered `could not set configuration value`, and from then on every
    `CONFIG SET traffic_capture on|off` in that process was refused too - on a
    fresh connection as well as the one that had been idle - while `PING`, `GET`
    and `CONFIG GET` kept working. Nothing was logged as `cannot set ...`, so it
    was a setter returning an error rather than a name being unknown or read
    only. A `CONFIG GET traffic_*` before the first set made it stick, reliably,
    which is what `test/trafficracetest.py` now does.

    **It no longer reproduces.** What was tried since:

      - 3 runs of the probe with that read removed, under TSan: clean.
      - 5 more with `CONFIG SET` restored to the old C-string argument reading
        through a temporary switch, under TSan: clean.
      - 25 fresh processes, each doing `barch.start()` then an immediate set with
        threads churning underneath, on the ordinary build: clean.
      - 6 runs pinned to one core with four busy loops on that same core - the
        `ci/tsan-stress.sh` trick for forcing unlucky interleavings: clean.

    **Two theories examined and rejected.**

      - *the argument read as a C string.* `CONFIG SET` was the only place in the
        command surface that treated an argument pointer as NUL terminated, which
        works only because the RESP parser writes a NUL over the CR after each
        argument. Measured: 7,200 pipelined and concurrent sets, and the C string
        never differed from the length view. Changed to `to_string()` anyway -
        depending on someone else's side effect is worth removing - but it is not
        the cause, and the switch above proves it.
      - *a startup race.* The 25 process and 6 starved runs above were built to
        catch `barch.start()` returning before the configuration is ready. They
        did not.

    What is left, and it is the likeliest thing: the build it was seen on was
    made before DONE 311 and 312 went in, so that process had the broken range
    walk and the truncated-prefix `lower_bound`. No mechanism has been found that
    connects either to `CONFIG SET` - nothing in `set_configuration_value` reads
    the store - so this is a suspicion, not a finding.

    What would settle it if it happens again: `BARCH_TRACE_CONFIG=1` now prints
    the name and value the server was actually asked to set, with their lengths,
    and the code the setter returned. That is the one instrument this was missing,
    and it is the reason the entry stays open rather than being deleted.

327. [Done] `-fanalyzer`: dropped the -Werror, triaged, one real trap fixed [14-09-2026] Nr 314 c908ca1

328. [Done] Acted on the cloud review: seven findings, seven fixes [15-09-2026] Nr 315 c908ca1

329. [Done] Compression on the sanitizer set, and what it found [15-09-2026] Nr 316 eb88f7f

330. [Done] The compression pass used the dictionary statics after they were destroyed [15-09-2026] Nr 316 eb88f7f

331. [Done] Three route calls built a `string_view` over a temporary [15-09-2026] Nr 316 eb88f7f

332. [Done] libstdc++ preloaded so ASan can see `__cxa_throw` [15-09-2026] Nr 316 eb88f7f

333. [Done] An ASan CI workflow, same set as TSan, compression on [15-09-2026] Nr 316 eb88f7f

334. [Done] The mutex suppressions blamed the wrong syscall [15-09-2026] Nr 319 38c2941

336. [Done] simdjson was pinned to `master`, so no two builds matched [15-09-2026] Nr 317 eb88f7f

337. The lock's per thread state moved behind getters.

    Asked for: `static inline thread_local` members may not be initialised for a
    thread that started before `main`, so wrap them in static getters returning a
    reference to a `thread_local` declared inside the getter.

    The three in `debuggable_server_lock`:

        static inline thread_local int tls_slot = -1;
        static inline thread_local hold_rec held[max_held];
        static inline thread_local int held_n = 0;

    `held` and `held_n` are the ones that matter. They are not diagnostics:
    `our_hold()` and `holds_this_shared()` read them to decide whether this
    thread already holds this lock, and both the acquire and the release paths
    branch on that answer. A thread reading them wrongly could skip an acquire
    and then release - an unbalanced unlock, which is exactly what the CI report
    says. So there is a mechanism, and it fits.

    What honesty requires saying with it: all three are POD with constant
    initialisers, `-1`, `{}` and `0`, so they are part of the module's TLS image
    rather than dynamically initialised, and the standard already promises a
    thread sees those values. Block scope is still the stronger form - it is
    initialised on first use per thread, with a compiler-managed guard, and it
    does not lean on the TLS image being in place in a library that python
    dlopens - and it costs nothing measurable, so this is worth doing whether or
    not it is the CI report's cause.

    One thing it does not fix, noticed on the way: `static inline` in a header
    means one copy per shared library. `_barch.so` and `liblbarch.so` are built
    from the same sources, so a process holding both has two `held` arrays, and a
    lock taken through one library and released through the other would see
    different state. Getters do not change that - a function local thread_local
    is per library too. Whether any process loads both is worth checking, and is
    its own entry if it does.

    What would settle whether it was the cause: CI. The report has never
    reproduced locally - not at `-O0`, not with the latch timeout at 1ms, not on
    one core, not under six busy loops - so the only evidence available is
    whether it recurs.

338. [Done] The module registered 347 shards while barchd used 17 [15-09-2026] Nr 320 38c2941

339. Seventeen shards surfaces the LRU stamp race on paths nothing suppresses.

    Found while measuring TODO 334, not looked for. The default shard count went
    from 347 to 17, and one chaos run under TSan went from reporting nothing to
    reporting 34 data races. Same code, same suppression file, same 8 second run:
    347 shards reports 0, 17 shards reports 34. Fewer shards means more threads
    on each one, so pairs that were spread thin enough never to overlap now do.

    `TestChaos` carries the `short` label, and both sanitizer jobs run that set
    with findings fatal (`SANITIZE_EXITCODE=66`), so as it stands the TSan job
    goes red on this.

    The one traced all the way is the LRU stamp again - DONE 295 put a write on
    the read path, `leaf::set_lru` does a one byte `fetch_or` under the shared
    latch, and the other side is a bulk page copy: `heap::buffer`'s constructor
    inside `logical_allocator::iterate_pages`. That is the same pairing
    `ci/tsan.supp` already argues is harmless for `shard::page` and
    `shard::glob`, and the argument carries over unchanged - single byte atomic
    write, only `leaf_lru_flag` differs between the two values, nothing that
    reads a copied page looks at that bit. What does not carry over is the
    suppression, because it names those two frames and not `iterate_pages`.
    The reader reaching it here is `has_container_of` through
    `sharded_store::with_key_read`, called from `RPOP`.

    So there are three ways out and they are not equally good:
      - name `logical_allocator::iterate_pages` in `ci/tsan.supp` too. Cheapest,
        and it grows the list of frames that have to be enumerated every time a
        new reader path reaches the stamp.
      - move the stamp off the read path, which TODO 306 item 5 already carries.
        That removes the whole family rather than one more frame of it.
      - leave the default at 347 in CI only. Dishonest: it would hide from the
        job the shape that is now the product's default.

    What has not been established: whether all 34 are this one family. The
    counts by frame - 12 `set_lru`, 27 `has_container_of`, 7 `make_leaf`, 6
    `free_leaf_node`, plus `logical_allocator::new_address` and `free` - suggest
    at least a second group around leaf allocation and freeing, and those are
    not obviously harmless. Reading a few of those reports is the next step, and
    it should happen before anything is suppressed.

340. [Done] Resident bytes per arena, with mincore [15-09-2026] Nr 321 0acdd7b

341. [Done] A subtotal of the named arena mappings [16-09-2026] Nr 322 0acdd7b

342. [Done] Luau states allocate through the heap namespace [16-09-2026] Nr 323 94a9e7c

343. [Done] The LRU stamp race, suppressed on the writer [16-09-2026] Nr 324 29b69ad

344. A leaf and node lifecycle race family, left over once the stamp went.

    Found by TODO 343's verification, not looked for. With the LRU stamp gone, a
    chaos run at 17 shards reports 1 and then 9 races in two runs against 34
    before, and none of them mentions the stamp at all - `set_lru`, `set_leaf_lru`
    and `set_flag` appear zero times. So removing it cleared its own family
    completely and uncovered another one underneath, varying run to run.

    By frame across those nine: `logical_allocator::new_address` 8,
    `art::free_leaf_node` 4, `art::encoded_node_content` 4, `art::make_leaf` 3,
    `logical_allocator::read` and `::free` 2 each. Allocation and freeing of
    leaves and nodes, in other words, which is the second group TODO 339 noted
    and called not obviously harmless.

    The one traced all the way is representative of the shape:

      - write, holding the write latch: `allocated += size` in
        `logical_allocator::new_address` (logical_allocator.h:981), under
        `art::make_leaf` from `shard::update`;
      - read, holding no write latch: `if (!allocated)` in
        `basic_resolve` (logical_allocator.h:585), under `read<art::leaf>` ->
        `peek_leaf` -> `art::iterator::key()`.

    `allocated` is a plain `uint64_t` at logical_allocator.h:440, and the read is
    not debug only: `test_memory` is 1 in src/constants.h for every build, so
    every `basic_resolve` tests it. That makes this one of the most travelled
    lines in the tree rather than an instrumentation corner like the
    `capture_writer_stack` family already suppressed here.

    What is not established, and matters before anything is changed: whether the
    reader legitimately lacks exclusion. A writer holds the unique latch, which
    drains readers, so a reader should not overlap it - but barch's readers are
    excluded by `write_intent` and the per-core slots rather than by a mutex TSan
    can see, and the only reason TSan knows about that at all is the
    `__tsan_acquire`/`__tsan_release` pair on the lock object. So this is either a
    real gap in the iterator's locking or a hole in what those annotations
    express, and the two need telling apart before either is called a bug.

    Worth more than the torn counter if it is real: the same `basic_resolve`
    resolves a pointer into the arena, and `new_address` can grow the arena with
    `mremap`, so a reader that is genuinely unsynchronised here is not reading a
    stale number, it is holding a pointer that may have moved.

    What would settle it: whether `art::iterator` holds the shard's shared latch
    across `key()`, and whether the report survives making `allocated` atomic -
    if it does, the exclusion is the problem and not the field.

    Note for CI, and it is the important part. Findings are fatal in the TSan
    job, so this family is enough to fail it - but only sometimes. Five chaos
    runs at the job's own `BARCH_TEST_SCALE=0.05`, same binary, stamp already
    gone: 0, 0, 4, 0, 0. Four runs in five report nothing.

    That explains the thing that looked like a puzzle. 0acdd7b and 94a9e7c have
    the same shard count and the same stamp, 0acdd7b was pushed on its own 39
    minutes earlier so it had its own run (the origin/main reflog shows two
    separate pushes), and 94a9e7c changes nothing that executes in that job -
    TestBarchd is not in the short set and the new functions are only reachable
    through KSRESIDENT. One passed and one failed because the job is a coin flip,
    and the CI failure reported exactly one race, which is the count most likely
    to come out zero instead.

    So a green TSan job is currently weak evidence: at 0.05 it would pass about
    four times in five with this family still present. Before the shard default
    changed the same test reported 0 races at 347 shards, so what happened is
    that a job which was genuinely clean became one that is usually clean. Worth
    deciding whether the job should run the set more than once, or at a larger
    scale, so that a pass means something.

345. [Done] The named subtotal now follows the mapping, not the config [16-09-2026] Nr 325 29b69ad

346. [Done] One function for the arena's usage counters [16-09-2026] Nr 326 29b69ad

347. [Done] The malloc mode for page data is gone [16-09-2026] Nr 327 29b69ad

348. [Done] barchd can bound its own cgroup memory.max [16-09-2026] Nr 328 29b69ad

349. [Done] Off releases the limit, if barch set it [16-09-2026] Nr 329 04794dd

350. [Done] The cgroup limit comes off at shutdown too [16-09-2026] Nr 330 04794dd

351. [Done] queue_file, Tape's QueueFile ported to C++ [16-09-2026] Nr 331 04794dd

352. [Done] aof_durability: none, timer, each or a byte threshold [16-09-2026] Nr 332 04794dd

353. [Done] An AOF record format with a crc32c [16-09-2026] Nr 333 04794dd

354. [Done] aof::log, with checkpoints meaning saved [16-09-2026] Nr 334 04794dd

355. [Done] The AOF write path hook [16-09-2026] Nr 335 6a3ba78

356. [Done] AOF replay on load [16-09-2026] Nr 336 6a3ba78

357. [Done] The change log is opt in per space [16-09-2026] Nr 337 dd325b1

358. [Done] Replay checks the log belongs to this space [17-09-2026] Nr 338 dd325b1

359. [Done] A change log nobody asked for is now said out loud [17-09-2026] Nr 339 dd325b1

360. [Done] Precompiled headers and a unity build for barchd [17-09-2026] Nr 340 dd325b1

361. [Done] Merge the two copies of the local filesystem helpers [17-09-2026] Nr 341 5b3d1bf

362. [Done] Say something on the blind returns in replay_change_log [17-09-2026] Nr 342 4e0dee0

363. [Done] Test the queue_file ring wrap and the truncated write [17-09-2026] Nr 343 ce84dd3

364. [Done] Defrag no longer aborts on a page holding a tombstone [27-09-2026] Nr 461 5da61cf

365. The ASan build directory is not trustworthy, and shares test fixtures.

    Three separate things found while trying the initialisation-order flags in
    it, none of them about barch's code:

    - It could not configure at all. Its simdjson clone predates the commit
      pin from TODO 336, so a reconfigure died with `fatal: reference is not a
      tree: f9c973a`. Fixed by fetching that commit into
      `cmake-build-asan/_deps/simdjson-src`, which means the ASan build had
      not been runnable since the pin changed.

    - It is configured `CMAKE_BUILD_TYPE=RelWithDebInfo`, the same as the
      ordinary build, so `TEST_BUILD_DIR` is `RelWithDebInfo` for both and
      both use the one shared `test/RelWithDebInfo` in the source tree.
      Building the ASan directory while the ordinary suite is running breaks
      the running suite: one pass failed with `Could not find executable
      /home/test/barch/test/RelWithDebInfo/TestStarter` for twenty odd tests,
      at exactly the minute the ASan reconfigure was replacing it.

    - Its `redispytest` run reports `shards [ 347 ]`, the old default, and
      creates 347 shard spaces, while the ordinary build reports 17. That is
      not explained. Ruled out: stale data in the working directory (moved
      aside, came back freshly written and still 347), a config file, the
      environment, and a leftover 347 in the sources. `CONFIG GET
      internal_shards` from that same module answers 17, and starting it by
      hand in an empty directory prints 17, so the two cannot both be right.
      Mixed vintage objects in that swig target is the suspicion - `--target
      barch` did almost no work when rebuilt - but it is a suspicion.

    The 347 matters because the only failure the ASan runs produced is tied to
    it: `assert(r.dbsize() == 4)` at redispytest.py:59, in about a third of
    runs, always in round 1, the round that sees that state. Four keys are
    expected - a, b, c from a pipeline plus hello.

    What would settle it: wipe `cmake-build-asan` and configure and build it
    from scratch, then see whether 347 and the dbsize failure survive. Nothing
    should be concluded about barch from that directory until then.

    On the flags themselves there is nothing to settle: 40 alternating pairs
    with and without `check_initialization_order`, `strict_init_order` and
    `intercept_tls_get_addr` failed 15 and 14 times respectively, all of them
    the dbsize assert, and not one sanitizer report of any kind in either arm.

366. [Done] A "queue" transport kind, backed by queue_file [18-09-2026] Nr 344 8a12090


367. [Done] Static libcurl bumped to 8.19.0 [18-09-2026] Nr 345 778b704

368. [Done] Send email from Luau over SMTP [18-09-2026] Nr 346 778b704

369. [Done] Range offsets by node counts [18-09-2026] Nr 347 053cb05

370. [Done] Range offsets documented [18-09-2026] Nr 348 d3463c9

371. [Done] Files routes can serve another key space [18-09-2026] Nr 349 d3463c9

372. [Done] Offset on the Luau range [18-09-2026] Nr 350 d3463c9

373. [Done] Offset on directory listings [18-09-2026] Nr 351 d3463c9

374. [Done] barch.fs.space for another space's files [18-09-2026] Nr 352 d3463c9

375. [Done] Coverage badge push survives main moving [18-09-2026] Nr 353 d3463c9

376. TestHashBenchy (zwbenchy.lua) sometimes hangs in the coverage job until
    ctest kills it at 600 s: runs 35138016417 (16-09-2026) and 35361987568
    (18-09-2026), 2 of the last 30 coverage runs. Otherwise it takes 9-22 s
    there and 4-6 s in the plain CI jobs, and it passed on the same commit
    in every other job, so it's a hang, not slowness. It's a hash mode
    benchmark - a million B.SET and B.GET with ordered_keys off, then
    B.CLEAR and B.SAVE, run through TestStarter against the valkey module -
    and touches none of the range code from 369. Nothing yet says where it
    stops: the log ends at the timeout with no output from the script, and
    the core dump step found no core because ctest's kill isn't a fault. What
    would settle it: a stack from the hung process, for instance ctest's
    timeout signal changed to one that dumps core, or a watchdog in the job
    that runs gdb on TestStarter's children after a few minutes.

377. [Done] RANDOMKEY walked a shard with no lock [18-09-2026] Nr 354 5ac19d6

378. [Done] sp:call runs a command in another space [19-09-2026] Nr 355 4e11e3b

379. [Done] Pooled async RESP client for Luau [19-09-2026] Nr 356 0a7593b

380. [Done] Coverage badge push fails on a dirty worktree [19-09-2026] Nr 357 8e0a1b0

381. [Done] SETF GETF KEYSF QUEUE REMF CALLF FUNCTIONS in the RESP index [19-09-2026] Nr 358 8e0a1b0

382. A graph API beside FS, keyed by edges rather than paths. Paths are not
    stored literally in key names. The store is the classic recursive
    relational tuple {parent_id, name, id}: interior nodes hold structure
    only (like directories), leaf nodes hold content like FS files, and any
    node may occur >= 1 times along different paths. Leaf content reuses the
    FS inode/chunks machinery verbatim (fs:i:/fs:c: keys); only the edge
    table is new. Both doors: GRAPH * over RESP mirroring FS
    (LS/STAT/GET/PUT/MV/CP/RM/MKDIR/RMDIR plus LINK/UNLINK and BFS/DFS) and
    barch.graph in Luau. Closed world: no HTTP files routes, no require()
    out of it, no fs_source fetching.

    Settled by question (20-09-2026): duplicate (parent_id, name) edges are
    allowed, each with its own edge id; path resolution takes the
    first-created edge and STAT shows edge ids for precise ops. Cycles are
    allowed between interior nodes, with BFS/DFS carrying a visited set and
    a max-depth guard; leaves are terminal and cannot have children. Both
    verbs: UNLINK removes one edge (node data goes when its last edge is
    gone, refcounted), RM deletes the node and every edge pointing at it.
    CP always duplicates bytes, LINK adds a second edge to the same node
    id. BFS/DFS start from a path (or id), return node id plus the path
    taken, first visit wins. Traversal queues/visited sets live in
    ephemeral per-command 1-shard scratch spaces with a named mapped file,
    destroyed at command end, not in std C++ containers.

    What is still uncertain: the exact key layout for nodes vs edges
    (graph:n:/graph:e:/graph:layout marker names, edge id allocation via
    ids.h blocks, refcount storage), how a 1-shard ephemeral scratch space
    with arena_dir/arena_map is created and torn down per command without
    leaking or racing the maintenance thread, whether graph leaves share
    fs:layout or need their own marker, the GRAPH subcommand argument shapes
    (BFS/DFS depth/LIMIT/OFFSET, LINK/UNLINK arity, STAT line format with
    edge ids), barch.graph function parity and ACL categories, eviction
    interplay (may_evict must refuse graph keys the way it refuses fs: ones,
    plus whole-node eviction story), and version/type metadata on leaves.
     Settle by building src/graph.h + src/graph_api.cpp onto staged/ids.h,
     registering GRAPH like FS, adding barch.graph beside barch.fs, and
     checking with a graphtest.py exercising duplicates, cycles, LINK/UNLINK
     vs RM, and BFS/DFS visit-once order.

383. [Done] Rewrite the user-facing prose in docs/index.html [20-09-2026] Nr 359 520be28

384. [Done] Rephrase remaining negative-logic sentences in docs/index.html [20-09-2026] Nr 360 520be28

385. [Done] Update limitations for the current roughly 512 KiB key/value budget [20-09-2026] Nr 361 520be28

386. [Done] Correct persistence wording in docs/index.html [20-09-2026] Nr 362 520be28

389. [Done] Document queue and cron services in docs/index.html [20-09-2026] Nr 365 520be28

390. [Done] Remove audience-irrelevant contrastive explanations from docs/index.html [20-09-2026] Nr 366 520be28

391. [Done] Create the documentation standard for future agents [20-09-2026] Nr 367 520be28

387. [Done] Graph edge ids widened to 16 hex [20-09-2026] Nr 363 afd983b

386. [Done] The unity build holds with the graph files in it [20-09-2026] Nr 362 afd983b

    The unity build did not hold with the graph files in it. Adding
    src/graph.cpp and src/graph_api.cpp forced a SKIP_UNITY_BUILD_INCLUSION
    carve-out in CMakeLists.txt, because the new files collided with names
    already taken in other translation units that land in the same unity
    batch. Renaming the helpers so every file compiles inside the batch is
    the fix; the carve-out goes away with it.

    Known collisions, all `static` or anonymous-namespace helpers that were
    fine alone and break once concatenated:

      - queue_file.cpp vs message_queue.cpp: both define put_u32 / get_u32 /
        put_u64 / get_u64 in an anonymous namespace - little endian on disk
        in one, big endian in the other, so they cannot share one either.
      - graph_api.cpp vs dir_api.cpp and fs_api.cpp: as_text, upper,
        option_at, ls_line are the same names with compatible but not
        identical shapes (ls_line takes a graph edge/node here, an fs
        entry there).
      - graph_api.cpp's own whole_number, stat_line, read_page and
        page_opts are unique today but sit in a bare anonymous namespace,
        so the next file with a helper of the same name breaks the same
        way.
      - graph.cpp already moved its helpers into `graph_anon`, which is
        why only the layout constant needed qualifying at the use site
        (graph_anon::LAYOUT_KEY / LAYOUT in batch::commit).

    Settle by giving each file's helpers a named home - graph_api_anon,
    queue_file_anon, message_queue_anon, following the graph_anon shape -
    deleting the SKIP_UNITY_BUILD_INCLUSION block, and rebuilding barchd
    with unity on. graphtest.py is the check that nothing renamed broke.

    Closed 20-09-2026 without the carve-out after all (see DONE 362): the
    named namespaces alone were not enough. `using namespace` at file scope
    still pulls both candidate sets into the unity TU, so the call sites go
    ambiguous again instead of resolving. The rename is what holds -
    qf_/mq_ prefixed codec helpers and graph_ prefixed api helpers - with
    the     namespaces kept as documentation of ownership. graph.cpp keeps its
    `using namespace ::graph_anon` because its helpers were already
    uniquely named (ghex16, gunhex, gquoted...).

387. Widen the graph edge id to 16 hex. Edge keys are `graph:e:<16 hex
    parent>:<8 hex edge>` and `graph:r:<16 hex child>:<8 hex edge>`
    (graph.h, graph.cpp `edge_key` / `rev_key` / `parse_edge`), so the edge
    half of the shared `ids.h` "graph" sequence caps at 2^32 while node ids
    run the full 2^64. A leaf PUT burns three ids (node, inode, edge) and a
    MKDIR two, so edge exhaustion arrives well before anything near 2^32
    writes. 16 hex costs 8 bytes per edge and reverse key - the two key
    prefixes stay the same length ratio as the FS chunk keys, which already
    carry `fs:c:<16 hex>:<8 hex>` without complaint at 524 KiB values.

    Settle by switching both key builders and every parser/scan that
    assumes the 8 (`parse_edge`, the `prefix.size() + 8` guards in the RM
    reverse-index walk, the shared-child probe and the lost[] recount, plus
    the graph.h layout comment) to a single shared constant, bumping
    `graph:layout` "1" to "2" since old 8-hex edge keys would otherwise half
    read as truncated 16-hex ones, and extending graphtest.py with a case
    that writes an edge id past 0xFFFFFFFF (via LINK with a forced high
    edge, or by driving the sequence there) and reads it back through LS,
    STAT, BFS and RM.

388. [Done] GRAPH LS of an empty directory, correctly empty [20-09-2026] Nr 364 afd983b

    MKDIR /x then MKDIR /wide read as a listing bug: `GRAPH LS /x` and
    `GRAPH LS /wide` each came back `[]` while `GRAPH LS /` named both. It
    is the correct answer - LS names a node's children, and two freshly
    made directories hold nothing (probed 20-09-2026: both edge keys in
    the store, `/` listing both, RESP RANGE over the parent-0 prefix
    returning both, and PUT /x/f.txt listing `[leaf 5 3 1 f.txt]`
    immediately after). No fault in `children_of`, the prefix range, or
    the page cap. Pinned in graphtest.py: two MKDIRs at the root, LS of /
    naming both, LS of each naming nothing.

389. [Done] NumKong matrix multiplication in stored Luau [21-09-2026] Nr 367 b5dee39

    `nk.matrix` userdata per dtype (f64/f32/f16/bf16) in nk_luau.cpp:
    nested-table or rows x cols construction, rows/cols/get/set, and
    `matmul` through unpacked `dots_unpacked` (C = A x B-transpose, the
    kernel's contract). Pinned in nkluautest.py with a hand-verified
    2x3 x 2x3 case.

390. [Done] SIMD packed GEMM behind nk.matrix matmul [21-09-2026] Nr 368 b5dee39

    `numkong_dispatch` static library (c/numkong.c + c/dispatch_*.c,
    dispatch 1, -march=native) linked into barch/lbarch/barchd/barchlua;
    `matrix_matmul` packs B once per call with serial fallback. 128x64 x
    256x64 went 0.8 to 0.5 ms/rep, same answers.

391. [Done] Error statistics for external monitoring [21-09-2026] Nr 369 b5dee39

    Five counters in statistics.h, all RESETSTAT-reset: function_timeouts
    + function_errors (pump_call finish), repl::refused_connections (both
    server.cpp refusal sites), repl::accept_errors, repl::net_errors.
    request_errors now bumps on every failed call reply (was repl-only).
    STATS + INFO MEMORY extended, new INFO ERRORS section carries the
    alert set. Pinned in errstatstest.py (TestErrStats).

392. [Done] SETF ... AOT: native code per stored function [21-09-2026] Nr 370 b5dee39

    Flag in either trailing position; AOT set in function_api.cpp per
    space-qualified key, read on cold compile, compile() on call().
    Native miss falls back to interpreter. ~12% on a float loop, same
    answers. Pinned in aottest.py (TestAot).

393. Silent death after SETF ... AOT + CALLF on a transport() function [21-09-2026]

    Probed 21-09-2026 on Release b5dee39 (0.5.8, dirty): a `vectors`
    space holding a 7,343-point HNSW graph (MiniLM-384, ~84 MB across
    25 arena snapshots in /tmp/opencode/vec-real/data, kept) plus a
    scratch `vecaot` space. `SETF VGRAPH ... AOT` then
    `SETF VECTORS ... AOT RELOAD` both answered OK; the first
    `CALLF VECTORS` (the call() usage listing) answered, the following
    `PARAMS` saw `Connection reset by peer`, and the server was gone:
    no crash/fatal/assert line in barchd.log, no snapshot write (data
    files untouched), no core. Same after restart: AOT reinstall OK,
    `CALLF VECTORS` OK once, dead on the next command.

    NOT reproduced 21-09-2026 on the installed release binary: the exact
    SETF/CALLF/PARAMS sequence plus SET/CLOSEST/TUNE/error paths, REMF
    cycles, fresh-connection PARAMS, double CALLF, pre-loaded 300-point
    graph flipped to AOT, and the literal bench setup() order all run
    clean against a copy of the kept data dir (probes /tmp/crashprobe*.py,
    14781-14796). Park+watchdog races (slow fills, tight deadlines,
    repeated and concurrent parks) also clean (14797-14849). Cause found
    22-09-2026 without reproducing the vectors sequence itself, see 394:
    the per-resume watchdog thread. Repinned as test/aotparkracetest.py
    (TestAotParkRace), which parks a hookless native frame on a slow
    foreign fill with the deadline inside the fill.

394. [Done] The AOT watchdog is a thread per resume [22-09-2026] Nr 371 b5dee39

395. [Done] nkf32vector took a binary buffer for a length [22-09-2026] Nr 372 b5dee39

396. [Done] Native code for transport methods and required modules [22-09-2026] Nr 373 b5dee39

397. [Done] The instruction budget raised where it could not yield [22-09-2026] Nr 374 b5dee39

398. [Done] The deadline watch asks for a slice as well as a deadline [22-09-2026] Nr 375 b5dee39

399. [Done] Nothing reported how much of the arena is reusable [22-09-2026] Nr 376 b5dee39

400. [Done] Every Luau state registers JIT unwind info with libgcc [22-09-2026] Nr 377 fb336e0

401. The AOT deadline watch writes a hook another thread is writing

    Found while checking 400 under TSan, and separate from it: TestAot and
    TestAotParkRace both report a write-write race on an 8 byte word, the
    watch thread at `deadline_watch::run` luau_driver.cpp:832 setting
    `lua_callbacks(w->L)->interrupt = function_interrupt` against
    `pump_call` luau_driver.cpp:4304 setting `cbs->interrupt = nullptr` on
    the same state as it arms a hookless resume. Both from 394/DONE 371,
    and DONE 371 describes the window itself - "a late firing writes the
    same hook the resume just restored".

    Not seen in CI because neither test carries the `short` label, so the
    TSan job has never run either of them.

    Luau sanctions the cross-thread write outright: lua.h:597 says
    "interrupt is safe to set from an arbitrary thread but all other
    callbacks are only safe to set from the main thread". So the VM's own
    contract says this is fine and TSan has no way to know it, which makes
    it a suppression rather than a fix - done in ci/tsan.supp, named on
    `deadline_watch::run` since the hook write is the only cross-thread
    access in it.

    What is not settled is whether `short` should pick these two up. They
    are the only coverage of the hookless path and they are the newest
    code in the tree, which is an argument for labelling them; against it,
    the pair costs about 9 s under TSan. Settled by deciding that, not by
    more probing.

402. [Done] A foreign flight's state read under one lock and written under another [22-09-2026] Nr 378 fb336e0

403. [Done] finish_fetch wakes a blocked session without the shard's latch [22-09-2026] Nr 379 fb336e0

404. [Done] NumKong's AMX kernels ask GCC 11 for an ISA it does not have [22-09-2026] Nr 380 fb336e0

405. NumKong is the last dependency still on a moving branch

    404 broke a green CI run with no change on our side: NumKong is
    declared `GIT_TAG main`, upstream grew AMX kernels, and the 22.04 job
    stopped compiling. The bf16 workaround a few lines above it arrived
    the same way.

    This is the argument TODO 336 already made for simdjson, written into
    CMakeLists right below the numkong block: "Every other dependency here
    is pinned and this one was not", with three consequences - build
    directories on different commits, a reconfigure that can fail outright,
    and a CI run that is not reproducible from the tree. All three apply
    here now.

    Not done as part of 404 because it is a choice rather than a fix, and
    because the same comment records the trap: `GIT_SHALLOW TRUE` cannot
    reliably fetch an arbitrary SHA, only a branch or tag tip, so pinning
    a commit means dropping GIT_SHALLOW or using a tag. NumKong's current
    checkout is in the build directories if a known-good commit is wanted.

    Settled by picking a commit or tag and deciding about GIT_SHALLOW, or
    by deciding that tracking `main` is worth the breakage and leaving it.

    cofetch was the other one and is no longer fetched at all - DONE 381
    vendored it to external/include, for this reason among others.

406. [Done] Concurrent http.request to one host serialises, via CURLOPT_PIPEWAIT [22-09-2026] Nr 381 fb336e0

407. [Done] Everything the GRAPH review found, fixed [22-09-2026] Nr 382 00e4d98

408. [Done] getJson and setJson on the store and on space handles [22-09-2026] Nr 383 00e4d98

409. [Done] parseJson for a subset of a stored object [22-09-2026] Nr 384 00e4d98

410. [Done] The reference page catches up with 382-384 [22-09-2026] Nr 385 00e4d98

411. GRAPH ids on a replica. GRAPH is registered write+data, so
    asio_resp_session.h forwards the whole command through `repl::call`.
    `LINK <node-id> <path>` and the `EDGE <id>` option on STAT, GET, UNLINK,
    RM and MV name things by id, and ids come out of blocks `reserve_ids`
    (ids.cpp) caches in process memory. A restart abandons the rest of a
    block, so after either side restarts the primary and the replica can hand
    out different ids for the same commands, and a replayed `LINK 42 /x`
    links whatever the replica's node 42 is. Settle by reproducing with two
    barchd instances: write nodes, restart the primary, write more, LINK and
    UNLINK EDGE by id, compare both graphs. If it reproduces, propose a fix
    and talk it through before changing how replication works.

    Reproduced 22-09-2026 with two release barchd instances, the primary
    PUBLISHing to the replica. Before the restart both sides agree (/c is 5
    on both). After it, the primary's next MKDIR /d is 65 and the replica's
    is 9, because the primary starts a new block at the stored counter while
    the replica keeps going through its old one. Then:

      - `LINK 65 /b/d_again` links /d on the primary and /n26 on the replica.
        Wrong node, no error anywhere. With fewer nodes after the restart
        the replica just has no 65 and the LINK fails there instead.
      - With /c2/x linked 56 times (first to /b, the rest to /a), `UNLINK
        /c2/x EDGE 152` drops the /b edge on the primary and one of the /a
        edges on the replica. Both still have 56 edges, so a count doesn't
        show it. An EDGE id the replica doesn't have fails there instead.
      - Neither shows up in the replica's log. `distribute()` in
        rpc/server.cpp only acts on net_error, so a replayed command that
        fails, or does the wrong thing, goes unnoticed.

    Found along the way: GRAPH is one command registered write+data, so
    LS, STAT, GET, BFS and DFS get replicated too. And the dispatcher calls
    `repl::call` before the command runs, not under the graph write lock,
    so two connections writing at once can queue in a different order from
    the one they committed in.

    Every write a commit makes goes through the one `staged ops` in
    `batch::commit` (graph.cpp), and the ids a commit takes are
    `first`..`first+wanted` (plus `first_inode` for leaves) in plan order.
    So there are two fixes that don't need GRAPH itself to change:
      A. replicate the effect: once `ops.commit` works, still holding the
         write lock, queue one record with the staged sets and removes plus
         the two counters as "at least". The replica applies it through one
         `staged` under its own graph write lock, and the dispatcher stops
         forwarding GRAPH.
      B. replicate the ids: forward the command from inside commit with
         `first`/`first_inode` attached, and have the replica take those
         instead of reserving.
    A is the recommendation, still to be agreed. The repro script is
    graphrepl.py in the session scratchpad and would become
    test/graphrepltest.py along with the fix.

412. [Done] barch.store.size(), and the float getters and setters [23-09-2026] Nr 387 f79c9f1

413. [Done] `--!native` as the lasting form of SETF … AOT [23-09-2026] Nr 386 a05774e

414. [Done] A string a stored function returns keeps a leading `$` [24-09-2026] Nr 417 b6abe7e

415. [Done] DICTIONARY GET and SET [23-09-2026] Nr 388 f79c9f1

416. [Done] Page walks over BEGIN-time pages, with free lists and stats, for backups [23-09-2026] Nr 389 f79c9f1

417. [Done] ROLLBACK puts back the allocator, not only the tree [23-09-2026] Nr 390 f79c9f1

418. [Done] Streaming save and load of a whole space [23-09-2026] Nr 391 f79c9f1

419. Streaming load of a range-sharded space. stream_load_space and
    StreamLoad refuse a space that is_stateful_sharding(), because a shard
    at a time isn't safe there: the range sweep moves keys between shards,
    which is why LOAD (repl_api.cpp) holds the whole space's write lock and
    rebuilds the routes before it lets go. Settle by collecting every
    shard's blocks first, then loading them all under
    `lock_space_write()` and rebuilding the routes, the way LOAD does. Then
    a round trip on a range-sharded space, saved while the sweep is
    running.

420. [Done] The lua test harness hung when valkey was slow to start [23-09-2026] Nr 392 f8fbff4

421. [Done] The range sweep stuck at a tie [24-09-2026] Nr 393 f8fbff4

422. Secondary indexes built on demand: numbered covers of a record's
    fields, so a query has an exact index to use without knowing in
    advance which one. Decided 24-09-2026: indexes are eventually
    consistent (see 423 for a synchronous flag), a query uses them only
    when a flag asks it to, and a space's indexes live in `<space>_ix`.

    Idea. For equality lookups on up to 8 fields, every subset of the
    fields has to be a prefix of some ordering of them. The fewest
    orderings that do that is C(n, n/2), from a symmetric chain
    decomposition (Greene-Kleitman): 6 for 4 fields, 20 for 6, 70 for 8,
    against 40,320 permutations. Each ordering is a chain, numbered in one
    byte. A 256-entry table maps an equality mask to its chain and the
    order of the fields in it. A range or sort field after the equality
    set needs more chains, added per query shape. Sliding windows (n-grams)
    are another strategy under the same path format.

    Pieces:
      - Registry: `<space>.index.<name>` in the configuration space, a JSON
        definition giving the source (composite, json or function), up to 8
        fields, the pinned tail count, the strategy (chains or window) and
        the state of each materialized chain (building or ready). Commands
        INDEX CREATE | DROP | LIST | STATUS | BUILD <chain>, and
        barch.index(name) in Luau.
      - Extractors: (key, value) -> up to 8 comparable_keys plus a tail.
        composite: the key's components after key_split, with the last
        `pinned` ones (the doc id in n-gram keys) kept last and never
        permuted. json: paths read from the value with simdjson, the source
        key as the tail. function: a stored Luau function that returns the
        fields.
      - Path: [strategy][chain id][fields in chain order][pinned tail or
        source key], written into <space>_ix. Fields are encoded once per
        record, and building a path is copying their bytes. A composite path
        holds every component, so the source key can be rebuilt from it
        without a lookup.
      - Upkeep, eventually consistent: shard::insert and shard::remove, the
        change log's two call sites, append {op, key, old value, new value,
        sequence} to a per-space index queue while under the shard latch,
        for spaces that have indexes. The maintenance thread drains it with
        no source latch held and writes the path differences through staged,
        for chains that are ready or building. Writing the index from inside
        the hook would take another space's latch while holding this one,
        the inversion ids.h warns about.
      - Build on existing data: mark the chain building, so the hook starts
        queueing changes for it, then walk the source in bounded chunks on
        the maintenance thread and write paths. Queued changes for a key the
        walk hasn't passed yet wait until it has, so an old value the walk
        read can't land after the change that replaced it. Ready when the
        walk ends. The alternative is a BEGIN snapshot plus the queue, which
        holds a whole-space transaction open for the length of the build.
      - Check on read: a hit through a chain rechecks the source record's
        fields and deletes the path when it no longer matches. That covers
        races, TTL expiry and anything the hook missed.
      - Queries, only when the flag asks for them: composite KEYS, SCAN and
        COUNT with wildcards in the leading components (the fixed ones
        become an equality mask, then one prefix range, then the source
        keys rebuilt), and a new FIND <index> field=value ... [LIMIT n]
        [WITHVALUES], with :find in Luau. With no ready chain, use the one
        whose prefix covers the most equality fields and filter the rest, or
        scan. Count the demand per mask, and past a threshold schedule BUILD
        for its chain: that's the on-demand part.

    Phase 1 done 24-09-2026, DONE 395: INDEX CREATE, LIST, CHAINS, BUILD,
    FIND and DROP over composite keys with a pinned tail.
    Phase 2 done 24-09-2026, DONE 401: writes and erases are queued by the
    shards and applied by the maintenance thread (and by FIND first), BUILD
    follows writes during its walk, and FIND checks its answers against
    the source. Bulk loads still bypass the hook. Phases 3 and 4 are still
    to come.

    Phases: (1) registry, composite extractor with a pinned tail, path
    builder, INDEX CREATE/LIST/BUILD with an explicit backfill, tried on
    n-grams. (2) The hook and queue, drained on the maintenance thread, and
    check on read. (3) The planner in composite KEYS/SCAN/COUNT behind the
    flag, and FIND. (4) json and function extractors, demand counting,
    automatic BUILD.

    Uncertain: the write cost per record at 6 and 8 fields in practice
    (paths share prefixes in the tree), what an index queue costs when
    writes are heavy, and the flag's name and form. Settle each phase with a
    test. The first measurement: bytes per record and inserts per second
    for n-grams, with 0, 1 and all chains built.

423. A flag to make an index synchronous. 422 keeps indexes eventually
    consistent, for reliable write performance. Some uses need a write and
    its index paths to land together. Settle by a per-index flag that
    writes the paths in the same call as the source write: after the
    source shard's latch is released, or holding both, source space
    before index space in the canonical order keyspace_locks.h sets. Then
    measure the write cost against the queued path, and test that a
    lookup through the index right after the write finds it with no wait.

424. [Done] The streaming save leaves BEGIN and COMMIT to the caller [24-09-2026] Nr 394 7d6c29c

425. Copy-on-write memory during BEGIN ... COMMIT. begin() maps a CoW
    region as large as the whole arena, and update_usage_stats counts all
    of it, although only pages that get written take physical memory. So
    a transaction on a big space looks like it doubles the space's memory
    as soon as it opens, which can trip max_memory checks and eviction.
    The first write to a page copies the whole 512K page, even for a few
    bytes, and commit copies whole pages back. A long BEGIN for a backup
    pays both for as long as it runs. Options: count only the pages
    actually copied; track and copy at 4K granularity inside a page (the
    modified flags are per page now, TODO 416); give pages back with
    MADV_DONTNEED at commit/rollback instead of munmap plus remap; or keep
    only the touched pages rather than a mirror of the arena. Settle by
    measuring RSS and the reported memory during a BEGIN on a large space
    with a steady write load, before and after, with pagewalktest and
    streambackuptest still passing.

426. A range from "an existing key plus a 0x00 byte" finds nothing.
    perm_index.cpp paged through a space by starting each page at the
    last key of the one before with a zero appended. That is the key's
    immediate successor, since stored keys are prefix free and end in 0.
    sharded_store::range answered nothing from there, so every index lost
    all but its first 1,024 records until the paging restarted inclusive
    and dropped the repeat. Something in the tree's lower bound (or
    make_merged / art::iterator) seems to mishandle a bound that extends a
    stored key. Settle by reproducing it directly: range(K + "\0", hi) on
    a space holding K and later keys, on both hash and ordered shards. Fix
    it if it's the tree, and check which other callers build successors
    that way (fs.cpp's past(), key_range.cpp).

427. [Done] Space handles kept past their call pointed into a freed interface [24-09-2026] Nr 396 65f4666

428. [Done] An oversized RESP argument gets a protocol error, not a hang [24-09-2026] Nr 397 65f4666

429. [Done] The function deadline does stop a save; the setting was the question [24-09-2026] Nr 398 65f4666

430. [Done] The Luau interfaces keep far fewer pointers stable by hand [24-09-2026] Nr 399 65f4666

431. [Done] A walk over barch.art() read freed memory once its handle was collected [24-09-2026] Nr 400 65f4666

432. GET and EXISTS answer for a key that has expired but hasn't been
    swept yet. `SET t v PX 50`, then after 300ms GET t still answers "v"
    and EXISTS t answers 1, while KEYS t leaves it out.
    sharded_store::exists goes through shard::search, which doesn't look
    at expiry. search_state does (it treats `expired()` as absent), and
    GET seems to take a similar route. Found while making INDEX FIND check
    its answers against the source (TODO 422 phase 2, which uses
    search_state for that reason). Settle by a test of GET, EXISTS, TTL
    and the store_access reads a script uses on a key just past its PX,
    then honouring expiry in the shared read paths so it doesn't depend on
    the sweep having run.

433. [Done] rangebalancetest wasn't built on CI [24-09-2026] Nr 402 7718822

434. [Done] A function's own deadline and slice, and deadlines that count running time [24-09-2026] Nr 403 2795c83

435. [Done] A blocking http/resp/mail wait comes off the deadline and stops at the wall ceiling [24-09-2026] Nr 404 2795c83

436. [Done] The queue consumer no longer holds a thread while a handler runs [24-09-2026] Nr 405 2795c83

437. [Done] Queue, cron and fs source calls keep their Luau states between calls [24-09-2026] Nr 406 2795c83

438. [Done] Process exit could hang with a maintenance thread in pindex::tick [24-09-2026] Nr 407 2795c83

439. [Done] A saved space counts as existing, so it's opened instead of refused [24-09-2026] Nr 408 c75e8e7

440. [Done] net_errors no longer counts a clean disconnect [24-09-2026] Nr 409 c75e8e7

441. [Done] barchd stops when it can't listen, and START says so [24-09-2026] Nr 410 c75e8e7

442. [Done] --bind is the address RESP listens on [24-09-2026] Nr 411 c75e8e7

443. [Done] TestFunctionLimits' crowd check no longer depends on the machine's speed [24-09-2026] Nr 412 c75e8e7

444. [Done] TestFunctionLimits' crowd and TestStreamBackup's SLOWSAVE, sized for slow CI runners [24-09-2026] Nr 413 640e0b9

445. [Done] The function deadline counts the call's CPU time [24-09-2026] Nr 414 640e0b9

446. [Done] CI runs its workflows one after another (experiment, judge by CI history) [24-09-2026] Nr 415 f993405

447. [Done] CI no longer pushes a Docker image [24-09-2026] Nr 416 f993405

448. [Done] Numeric key ordering, codec overflow and the key terminator guard [25-09-2026] Nr 418 fb8fb61

449. [Done] Glob bracket bounds, a null bulk in a request, and the 32-bit key size [25-09-2026] Nr 419 fb8fb61

450. [Done] Transactions in a space with no Raft, atomic in the change log [17-10-2026] Nr 654 0a39038

451. [Done] A merge between spaces decodes compressed values, and inserts what it recoded [25-09-2026] Nr 420 ea7d0b2

452. [Done] SAVE on a hash-sharded space could lose writes from the change log [25-09-2026] Nr 421 121a936

453. [Done] storage_release and read_lock_t kept source locks after a timeout [25-09-2026] Nr 422 121a936

454. [Done] LFU eviction took no latch, and turns out to evict nothing [25-09-2026] Nr 423 121a936

455. [Done] Valkey module wrappers that called the wrong handler [25-09-2026] Nr 424 121a936

456. [Done] LFU eviction runs on the LRU clock [19-11-2026] Nr 894 61fa2c7

457. [Done] CI workflows run in parallel again [25-09-2026] Nr 425 0a233dd

458. [Done] barch.store.getDictionary / setDictionary [25-09-2026] Nr 426 e322bd8

459. [Done] TestDictionaryBinding turns compression off itself [25-09-2026] Nr 427 6a7792a

460. [Done] A write the change log refused is taken back [26-09-2026] Nr 428 c340752

461. [Done] Range-sharded change log replay routes by key [26-09-2026] Nr 429 c340752

462. [Done] A range-sharded space's interval save saves the whole space [26-09-2026] Nr 430 c340752

463. [Done] Ordered-set writes hold the set's shard lock [26-09-2026] Nr 431 c340752

464. [Done] A shard's two files are saved as one pair, and synced [26-09-2026] Nr 441 c340752

465. [Done] A save writes from frozen pages, so the space keeps answering [26-09-2026] Nr 442 c1ff4df

466. [Done] A torn change log record is cut off as the log opens [26-09-2026] Nr 432 c340752

467. [Done] A concurrency test for the ordered-set race [26-09-2026] Nr 433 c340752

468. [Done] ZINTER and ZDIFF let go of one set before reading another [26-09-2026] Nr 434 c340752

469. [Done] Sorted-set writes the shard refused answer with an error [26-09-2026] Nr 435 c340752

470. [Done] A refused sorted-set STORE leaves its destination as it was [26-09-2026] Nr 436 c340752

471. [Done] A change log reservation holds its room against other writers [26-09-2026] Nr 437 c340752

472. [Done] A test for the sorted-set STORE fallback clear [26-09-2026] Nr 438 c340752

473. [Done] A tree node's prefix length no longer wraps at 256 [26-09-2026] Nr 439 c340752

474. [Done] The key size limit is tied to the prefix length's range [26-09-2026] Nr 440 c340752

475. [Done] A big pipeline of GETs comes back as a broken RESP stream [26-09-2026] Nr 443 c1ff4df

476. [Done] LOAD and RELOAD say when a shard did not load [26-09-2026] Nr 444 c1ff4df

477. [Done] A flushed shard is saved as an empty pair; the empty-save shortcut is kept [26-09-2026] Nr 445 c1ff4df

478. [Done] FLUSHDB and FLUSHALL are in the change log [26-09-2026] Nr 446 c1ff4df

479. [Done] LOAD checkpoints the change log, and a failed RETRIEVE logs its clear [26-09-2026] Nr 447 c1ff4df

480. [Done] RETRIEVE copies a key space from another barch [26-09-2026] Nr 448 1b77515

481. [Done] One lock order for a shard, and shards no longer clear routes [26-09-2026] Nr 449 1b77515

482. [Done] The old compiled-out shard streaming code is gone [26-09-2026] Nr 450 6d38871

483. [Done] Sweeps log their evictions, and a replay can go over max_memory [26-09-2026] Nr 451 c8d7871

484. [Done] Interval saves checkpoint a hash-sharded space's change log [26-09-2026] Nr 452 c8d7871

485. [Done] Replication reconnects, keeps what it couldn't send, and keeps order [26-09-2026] Nr 453 c8d7871

486. [Done] Update commands are in the change log [26-09-2026] Nr 454 c8d7871

487. Secondary indexes aren't told about evictions or update commands. A shard
    tells its space's indexes about a write through `index_to->changed`, and
    only two paths call it: `opt_rpc_insert` (SET and the other inserts) and
    `remove` (DEL). Two paths that change keys don't:
      - `evict_logged`, which every eviction and expiry sweep goes through
        (DONE 451). An evicted or expired key stays in the index, so an index
        lookup can name a key that isn't there any more;
      - `update` (DONE 454): INCR, EXPIRE, PERSIST, GETEX, HINCRBY and the
        rest. If an index covers a value those change, it keeps the old one.
    Plain `evict` should stay silent: defrag lifts a key out with it and puts
    it straight back, and `restore` uses it to undo a refused write. Found
    while fixing TODO 483 and 486, not tested. What's uncertain is how much
    this shows: whether an index lookup already re-reads the key and drops what
    it doesn't find, which would make a stale entry after an eviction invisible
    and leave only the update case wrong. Also worth checking: whether a clear
    (FLUSHDB) empties the indexes. Settle with a test on a space with an
    index (the shape of permindextest.py): index a field, evict or expire a
    key and query, then INCR or HINCRBY an indexed value and query again.

488. [Done] A stalled client's KEYS no longer holds up every other KEYS [26-09-2026] Nr 455 5da61cf

489. [Done] A protocol error lets its session go, and doesn't close the socket under the collector [27-09-2026] Nr 463 5da61cf

490. [Done] A client that pipelines faster than it reads no longer grows the server [26-09-2026] Nr 456 5da61cf

491. [Done] KEYS no longer pads its reply with nils [26-09-2026] Nr 457 5da61cf

492. [Done] CLIENT LIST reports omem and oll [26-09-2026] Nr 458 5da61cf

493. [Done] max_memory counts connection buffers [26-09-2026] Nr 459 5da61cf

494. [Done] STATS reports max_spin and local_calls in their own fields [26-09-2026] Nr 460 5da61cf

495. [Done] SWIG reruns when a header barch.i includes changes [26-09-2026] Nr 462 5da61cf

496. [Done] stream_wait lets a stalled session go, and 489 is merged in [27-09-2026] Nr 465 959f839

497. [Done] A locked region's reads no longer wait on its own write lock [27-09-2026] Nr 464 959f839

498. [Done] Replication sends what the shard did, not what the binding was asked [27-09-2026] Nr 466 959f839

499. [Done] A change log that can't sync stops taking writes, and never reuses a sequence [27-09-2026] Nr 467 959f839

500. [Done] TestKeysStall under TSan: the glob counter race was the hang [27-09-2026] Nr 468 959f839

501. [Done] A shard whose load failed is no longer saved over its files [27-09-2026] Nr 469 cf851e6

502. [Done] Replication refuses a gap instead of going on over it, across restarts too [27-09-2026] Nr 470 cf851e6

503. [Done] A replica no longer takes the primary's shard numbers on trust [27-09-2026] Nr 471 cf851e6

504. [Done] A RETRIEVE only touches its own space's primary, and a refused primary can't skip what it dropped [27-09-2026] Nr 474 cf851e6

505. [Done] Writes between RETRIEVE and PUBLISH are counted, and a replica holds a stream instead of refusing it [27-09-2026] Nr 475 cf851e6

506. [Done] Builtin writes reach replicas once, as records, and nothing needed the plain command [27-09-2026] Nr 472 cf851e6

507. [Done] Value's string_view operator is gone [27-09-2026] Nr 473 cf851e6

508. [Done] A primary that restarts without a clean stop has every space it holds copied again [27-09-2026] Nr 476 cf851e6

509. [Done] A silent client or an accept error no longer stops new connections [27-09-2026] Nr 477 008bbaf

510. [Done] A shard's two arena snapshots load as a pair or not at all [27-09-2026] Nr 478 008bbaf

511. [Done] A queue keeps its sequence and its unfinished deliveries over a restart [27-09-2026] Nr 479 008bbaf

512. [Done] Glob perf test interleaves its timings and re-measures before failing [27-09-2026] Nr 480 008bbaf

513. [Done] The C++ test binaries run under the sanitizer wrapper [27-09-2026] Nr 481 008bbaf

514. [Done] The lua tests aren't registered in a sanitizer build [27-09-2026] Nr 482 008bbaf

515. [Done] A torn queue record costs what's damaged, not the queue [27-09-2026] Nr 483 008bbaf

516. [Done] A queue follows its declaration after it's opened [27-09-2026] Nr 485 cf27e54

517. [Done] A server restart doesn't hand a queue message out twice [27-09-2026] Nr 484 008bbaf

518. [Done] A space's dictionary and its compressed values stay tied together [27-09-2026] Nr 486 cf27e54

519. [Done] A save holds both sides of a write that changed two shards [27-09-2026] Nr 487 cf27e54

520. [Done] A replay doesn't put an older value over a newer one in a shard file [27-09-2026] Nr 488 cf27e54

521. [Done] A RETRIEVE brings the source's dictionary with the space [27-09-2026] Nr 491 cf27e54

522. [Done] An unused change log is moved aside before the first save made without it [27-09-2026] Nr 489 cf27e54

523. [Done] The change log is on disk before the shard files that depend on it [27-09-2026] Nr 490 cf27e54

524. [Done] A RETRIEVE that fails or is killed partway doesn't bring back the writes it replaced [28-09-2026] Nr 496 cf27e54

525. [Done] A replica isn't left holding a space its primary emptied before a crash [28-09-2026] Nr 495 cf27e54

526. [Done] barch's files stay where they started when the working directory moves [28-09-2026] Nr 498 cf27e54

527. [Done] Meta keys: the id counters, the layout markers and the dictionary live in the space [28-09-2026] Nr 499 cf27e54

528. [Done] Eviction no longer takes the fs and graph id counters [28-09-2026] Nr 492 cf27e54

529. [Done] The function and id counter eviction tests can't pass by luck [28-09-2026] Nr 494 cf27e54

530. [Done] The eviction sweep that stopped with keys left wasn't a bug [28-09-2026] Nr 493 cf27e54

531. [Done] INFO SHARD <key> names the shard the key is really on [28-09-2026] Nr 497 cf27e54

532. [Done] A save made with the latch held syncs the change log first, and already did [28-09-2026] Nr 502 212a052

533. [Done] barchd, the Valkey module and the bindings stop every background thread before the statics go [28-09-2026] Nr 503 212a052

534. [Done] A space keeps every dictionary it has had, and every shard file carries them [28-09-2026] Nr 504 212a052

535. [Done] keys_evicted counts evictions, not keys defrag moved [28-09-2026] Nr 505 212a052

536. [Done] RANDOMKEY answers a key when the space has one [28-09-2026] Nr 500 212a052

537. [Done] The file store refuses a layout it doesn't know [28-09-2026] Nr 506 212a052

538. [Done] A SIGTERM doesn't wait for a KEYS reply nothing will send [28-09-2026] Nr 507 212a052

539. [Done] ROLLBACK puts back the files and the change log too [28-09-2026] Nr 508 212a052

540. [Done] MSETNX checks and writes as one step [28-09-2026] Nr 509 212a052

541. [Done] A directory import stays inside the directory [28-09-2026] Nr 510 212a052

542. [Done] Only barch.auth makes an HTTP session [28-09-2026] Nr 511 212a052

543. [Done] ROLLBACK on a range-sharded space puts the routes back too [28-09-2026] Nr 512 212a052

544. [Done] A remembered file source miss goes when its ttl does [28-09-2026] Nr 515 e30a40c

545. [Done] The second writer in the build directory was rangeroutetest's SAVEALL [01-10-2026] Nr 535 0e33aa2

546. [Done] TestQueueConsumer waits for the backlog's last message to go [28-09-2026] Nr 513 212a052

547. [Done] The HTTP servers set crow's log level once [28-09-2026] Nr 514 212a052

548. DBSIZE counts meta keys, which every walk hides. The CI's ASan and TSan jobs
    (run 36443531376 and 36443531005, 28-09-2026) failed TestAsyncPipeline on
    `VALUES * COUNT == DBSIZE`: they run with `BARCH_COMPRESSION=zstd`, the space
    trains a dictionary, and the dictionary is the meta key `dict` (TODO 527),
    so DBSIZE was 463 against 462 visible keys. Reproduced locally the same way;
    without compression they agree. DONE 499 kept meta keys in DBSIZE because
    the id counters used to be plain keys, but HTTP sessions are meta keys now
    too (TODO 542), one per login. Settled when DBSIZE counts what KEYS, SCAN
    and VALUES can see, checked with compression on.

549. TestTrafficRace scales its run time twice. `scale.env_float("PROBE_SECONDS",
    scale.scaled_seconds(12.0, 2.0))` takes the already scaled 2 s floor and
    scales it again, so under the CI's `BARCH_TEST_SCALE=0.05` the race runs for
    0.1 s, one or two flips of capture, and sometimes no write lands while it's
    on: "capture was on and wrote nothing". Failed in both CI sanitizer jobs of
    run 36443531xxx and twice locally, passed on the next try. Settled when it
    runs at least the floor, and passes repeatedly at the CI scale.

550. `stop_background_threads` (TODO 533) builds the space registry at exit when
    nothing built it before, just to find no spaces in it: `import barch` then
    exit logs "Starting Barch" after the process is done. Building a function
    static while the exit handlers run is asking for trouble. Settled when the
    stop leaves an unbuilt registry alone.

551. A `BARCH_*` setting applied at import pins the data directory where the
    import happened. Found looking at the CI's TestTrafficRace failures: every
    CI job sets `BARCH_COMPRESSION=zstd`, the Python module applies it as it's
    imported, and `ApplyCompressionType` opens the default space to push it
    down - which loads its files and pins the data directory (TODO 526) before
    the script has moved to its own. So in the CI every embedded test keeps its
    data in the shared build directory, which is likely TODO 545's cause as
    well. `ApplyOrderedKeys`, `SetOrderedKeys`, `ApplyHybridKeys` and
    `ApplyEvictionType` open the default space the same way. Reproduced in
    datadirtest.py: with the setting in the environment, import in one
    directory and start in another - every file went where it was imported.
    Settled when applying a setting doesn't open a space that isn't open.

552. A stored function calling another through `barch.call("CALLF", ...)`, from
    an HTTP handler, is refused with "FUNCTION cannot call 'CALLF', it blocks",
    and several of those at once take the server down. Reported 28-09-2026 with
    a function that writes a million random keys (`slice_insns` 200000,
    `deadline_ms` 30000). Reproduced against barchd: one request answers the
    refusal, six at once end barchd with SIGILL. Settled when the crash is found
    and fixed, and when it's decided whether a function calling another through
    CALLF should work - with a test for both.

553. [Done] Lock order inversion between space registry and config_mutex [29-09-2026] Nr 516 7d82652

554. [Done] get_hybrid_keys read its setting without config_mutex [29-09-2026] Nr 517 7d82652

555. [Done] TestFunctionLimits' crowd connects first and sends together [29-09-2026] Nr 518 7d82652

556. [Done] TestQueueConsumer waits for a disabled queue's count [29-09-2026] Nr 519 0be39d2

557. [Done] service() declares a service, and transport() still does [29-09-2026] Nr 520 672a2dd

558. TestPermIndex failed once in a full `ctest -j4` run on 29-09-2026: "after
    writes and erases, 4 FINDs differ from brute force". It passed 8 of 8 on its
    own straight after. Nothing it touches changed in that session. Settled when
    it's known whether the index can really answer wrong under load, or whether
    the test compares against a brute force pass that runs before the index
    catches up.

559. [Done] Luau call interfaces shared between threads and outliving their caller [30-09-2026] Nr 521 727bb68

560. [Done] An HTTP slot lets a route's old handlers go [30-09-2026] Nr 522 6c48abc

561. [Done] Globals built on first use no longer read themselves before the lock [30-09-2026] Nr 523 6c48abc

562. [Done] REMF goes through functions::remove [30-09-2026] Nr 524 6c48abc

563. [Done] TestRangeShardRouting works in a directory of its own [30-09-2026] Nr 525 6c48abc

564. [Done] Every test ctest runs keeps its shards in a directory of its own [30-09-2026] Nr 526 6c48abc

565. [Done] TestDefragTomb says why defrag didn't run [30-09-2026] Nr 527 24b5f37

566. [Done] The Coverage job runs the glob performance tests on a smaller corpus [30-09-2026] Nr 528 24b5f37

567. [Done] A native function requiring a module inside call() is still bounded [30-09-2026] Nr 529 c58f6c4

568. [Done] The park scan that no longer decided anything is gone [30-09-2026] Nr 530 c58f6c4

569. [Done] Lists, hashes and ordered sets refuse a range sharded space [01-10-2026] Nr 531 0e33aa2

570. [Done] A store saved range sharded is refused a hash routed load [01-10-2026] Nr 533 0e33aa2

571. [Done] One process to a data directory and to a change log directory [01-10-2026] Nr 534 0e33aa2

572. [Done] Kept HTTP requests refused on every thread, handle metatables locked [01-10-2026] Nr 532 0e33aa2

573. [Done] TestReplSync waits for what it checks, not a fixed time [01-10-2026] Nr 536 0e33aa2

574. [Done] Three Luau binding faults from the audit: request leak, test_udata stack, transport refs [01-10-2026] Nr 537 cff72b4

575. [Done] Three Luau hardening items: http_vm_call cleanup on throw, constructor guards, crow metatable lock [01-10-2026] Nr 538 cff72b4

576. [Done] A nested CALLF clearing its caller's run context - not a bug, guard test added [01-10-2026] Nr 539 cff72b4

577. [Done] TestFetchLuau's 4 MB request test made sanitizer-safe [01-10-2026] Nr 540 cff72b4

578. [Done] Build time shown next to the version in the barchd startup banner [02-10-2026] Nr 541 03362cf

579. [Done] Build time added to barchd --version and the usage header [02-10-2026] Nr 542 03362cf

580. [Done] barchd -g / --from-git installs git repositories on startup [02-10-2026] Nr 543 03362cf

581. [Done] The static bloom filter read without a lock while it was being written [02-10-2026] Nr 544 03362cf

582. [Done] package.luau: a git repository that says how it is installed [02-10-2026] Nr 545 5274819

583. [Done] The git poller ran syncs beside FUNCTIONS SYNC, and ignored its interval [02-10-2026] Nr 546 5274819

584. [Done] A git repository set up while the server runs is polled without a restart [02-10-2026] Nr 547 5274819

585. [Done] package.luau depends: a package that pulls more repositories, transitively [02-10-2026] Nr 548 e8217df

586. [Done] The shop depends on accounts, a repository of its own [03-10-2026] Nr 549 69ec519

587. [Done] The accounts url is https://github.com/tjizep/barch-accounts [03-10-2026] Nr 550 69ec519

588. [Done] examples/accounts points at the GitHub repository [03-10-2026] Nr 551 69ec519

589. [Done] The shop's catalog load: redis-cli --pipe never worked against barchd [03-10-2026] Nr 552 69ec519

590. [Done] The shop lives at https://github.com/tjizep/barch-shop [03-10-2026] Nr 553 02120d5

591. [Done] The key space viewer is https://github.com/tjizep/barch-spaces [03-10-2026] Nr 554 02120d5

592. [Done] TSan on CI: functions_dir read by the git poller with no lock [03-10-2026] Nr 555 02120d5

593. [Done] Versioned library packages in a repository graph [03-10-2026] Nr 556 bb1d20d

594. [Done] The repository space is the server's to write [03-10-2026] Nr 557 bb1d20d

595. [Done] A library pin set switches whole, and with the code [03-10-2026] Nr 558 bb1d20d

596. [Done] A replaced pin set is kept while any call is still on it [03-10-2026] Nr 559 bb1d20d

597. [Done] STL like containers over a scratch space [03-10-2026] Nr 560 4863c46

598. [Done] A Windows build on GitHub [04-10-2026] Nr 561 a0a8192

599. [Done] The Python binding and its tests on Windows [06-10-2026] Nr 562 5b2446f

600. [Done] Pin NumKong, and fail the Windows job on a failing Python test [06-10-2026] Nr 563 fa333eb

601. [Done] The MySQL and PostgreSQL clients in the Windows build [06-10-2026] Nr 564 fa333eb

602. [Done] Two Linux CI failures on fa333eb: unlocked store.size(), TestDefragTomb timing [06-10-2026] Nr 565 fa333eb

603. [Done] TestFunctions' size() churn check timed out under TSan [06-10-2026] Nr 566 df61dc1

604. [Done] A consumer tick could undo a queue's new declaration [06-10-2026] Nr 567 bc55714

605. [Done] active_defrag changed at runtime reaches the spaces already there [06-10-2026] Nr 568 564dc24

606. The Windows smoke test's SAVE timed out once on d05326c (10 s socket timeout,
    50,000 keys in file backed arenas) and passed on a rerun; locally it takes well
    under a second. Make win32/smoke_test.py print how long each SAVE takes, so a
    slow runner shows up as a number before it becomes a timeout. Settled when the
    timing prints locally and on the Windows CI job.

607. [Done] Clustering and Raft replication design in docs/CLUSTERING.md [07-10-2026] Nr 569 405aa7b

608. [Done] Cluster key space, per-space Raft and page layout in docs/CLUSTERING.md [07-10-2026] Nr 570 405aa7b

609. [Done] Phase 0 spike: NuRaft and libgossip with barch's asio [07-10-2026] Nr 571 405aa7b

610. [Done] Phase 1: the cluster space and one Raft space [07-10-2026] Nr 572 405aa7b

611. [Done] Phase 2: snapshots, catching up from one, and learners [07-10-2026] Nr 573 405aa7b

612. [Done] Phase 3: many spaces, spread leaders, layout tags, logical copies [07-10-2026] Nr 574 405aa7b

613. [Done] Phase 4: routing, leader leases and follower reads [07-10-2026] Nr 575 8a4251b

614. [Done] Locks with fencing tokens in a Raft space [07-10-2026] Nr 576 8a4251b

615. [Done] Spaces split over several Raft groups [07-10-2026] Nr 577 8a4251b

616. [Done] Splitting a Raft group live [07-10-2026] Nr 578 8a4251b

617. [Done] Tests for the live split's write fence and its retry [08-10-2026] Nr 579 8a4251b

618. [Parked 08-10-2026] Raft over the RESP port. Asked for on 08-10-2026: carry each
   group's Raft messages as a `RAFT <group> <payload>` command on the node's normal RESP
   port, on a dedicated Raft executor, with NuRaft's TCP transport on `raft_port` kept
   behind a setting. Parked before any code changed, on what the design turned up:
   - NuRaft's side is small: an `rpc_listener` and an `rpc_client_factory` (dispatch on
     a `resp://host:port/<group>` endpoint, else hand off to `asio_service`), our own
     encoding of `req_msg`/`resp_msg`/`log_entry`, and `asio_service` kept as the timer
     scheduler. Replies can go as raw bulk strings written with `push_vt`; no hex.
   - The hard part is in barch: a dedicated executor only runs the call. Reading the
     socket is still done by the RESP unit thread the connection landed on, round
     robin, and a replicated write blocks that thread until it commits. Writes filling
     every unit on every node would stop Raft traffic being read at all, and leases
     would run out and leaders step down.
   - Ways out, none cheap: run Raft-space writes (and the CLUSTER calls that commit or
     call other nodes) on `workers` instead of the unit threads, which needs the
     session's `raft_session` shared between the caller's copies or pipelined
     `CLUSTER INDEX` goes stale; or peek at the first command in `read_first_byte` and
     put RAFT connections on a unit of their own, which Windows can't do, since its
     sockets are accepted straight onto a unit.
   Settled when one of those is chosen and the transport passes the cluster tests on
   both transports, a test that fills the RESP threads with blocked writers still
   commits, and TSan is clean.

619. [Done] A CI workflow for the cluster [08-10-2026] Nr 580 8a4251b

620. [Done] The Raft port's security [08-10-2026] Nr 581 8a4251b

621. [Done] A rebuild left its space unbound while it copied [08-10-2026] Nr 582 8a4251b

622. [Done] The scan worker count raced with saves and other scans [08-10-2026] Nr 583 8a4251b

623. [Done] A race in NuRaft on a commit's result code [08-10-2026] Nr 584 8a4251b

624. [Done] Cluster performance, measured [08-10-2026] Nr 585 8a4251b

625. [Done] The leader's log is synced in the background [08-10-2026] Nr 586 8a4251b

626. [Done] Writes waiting on Raft no longer hold their RESP thread [08-10-2026] Nr 587 8a4251b

627. [Done] A member copying a snapshot outlives the snapshot's source [08-10-2026] Nr 588 8a4251b

628. [Done] A group keeps its leader when a member is down or busy copying [08-10-2026] Nr 589 8a4251b

629. [Done] Raft TLS certificates are checked once before any handshake [09-10-2026] Nr 590 8a4251b

630. [Done] Raft log syncs, counted against the writes they cover [09-10-2026] Nr 591 8a4251b

631. [Done] More shards for replicated spaces [09-10-2026] Nr 592 8a4251b

632. [Done] A replicated write waits on its key, not its shard [09-10-2026] Nr 593 8a4251b

633. [Done] TestClusterLiveness's long-copy check lost the lease to its own setup [09-10-2026] Nr 594 50ba6e7

634. [Done] The Windows runner skips cluster tests on a build without the cluster [09-10-2026] Nr 595 dd02be5

635. [Done] A learner that keeps up under steady writes is made a voter [09-10-2026] Nr 596 dd02be5

636. [Done] A member copying a snapshot under writes catches up after one copy [10-10-2026] Nr 599 9443a85

637. [Done] Cluster tests retry a read until a leader answers it [10-10-2026] Nr 597 d7f917d

638. [Done] A stopping group starts no new copy or save, and TSan follows the arena's moves [10-10-2026] Nr 598 d7f917d
639. Many shards cost too much RSS because each arena maps whole 512 KB pages. Asked
   for on 10-10-2026, worked on the `feat/last_page_size` branch, with asan and tsan builds
   only while it's being built. The idea is to keep 512 KB logical pages but let the
   arena map the last page in smaller steps, growing it with mremap as data lands on
   it, so callers still see a full page. Things that assume the mapping is whole pages:
   the `storage` footer at `page_size - sizeof(storage)` (hash_arena.cpp, shard.cpp),
   `max_accessible_page` and `pop_last` (hash_arena.h), CoW copies of whole pages, the
   spare page `page_extension_on_allocation` always maps, and page walks that count
   pages as `page_data_size / page_size`. RSS (not just `vmm_allocated`) was seen to drop
   with smaller pages or fewer shards, but which path actually touches the untouched
   part of a page isn't known yet (THP is madvise only, so it isn't that). Settled when
   a many-shard RSS measurement before and after shows the drop, and the asan and tsan
   short sets pass on the branch.

640. [Done] TestClusterLock's contenders carry on through a leader change [10-10-2026] Nr 600 9443a85

641. [Done] A leader keeps leading while its followers' disks are slow [10-10-2026] Nr 601 9443a85

642. [Done] A slow cluster group keeps up with heartbeats, and its nodes stop promptly [12-10-2026] Nr 609 15eb50b

643. [Done] INDEX FIND waits for a drain the maintenance thread has under way [10-10-2026] Nr 603 bbec7c8

644. [Done] Defrag doesn't shrink an arena a save is writing from [13-10-2026] Nr 611 aff4c22

645. [Done] Cluster tests hold up at CI's write rate [10-10-2026] Nr 602 bbec7c8

646. [Done] barchd says what and where when it crashes [11-10-2026] Nr 608 15eb50b

647. [Done] build-win/ got committed [11-10-2026] Nr 604 7217e13

648. [Done] HTTPS from luau's http.request fails on Windows [11-10-2026] Nr 605 a14d199

649. A GitHub release should carry the Windows build as windows-amd64-<version>.zip.
   Asked for on 11-10-2026 ("can we add a windows-amd64-{barch version}.zip file to the
   artifacts if we create this as a github release"). windows.yml already publishes
   barchd-windows-x86_64.zip on a tag build; rename that one, with the version taken
   from the tag (v0.5.8b gives 0.5.8b). Settled when a tagged release has
   windows-amd64-<version>.zip with barchd.exe and README.md in it.

650. [Done] README.md says nothing about Windows [11-10-2026] Nr 606 647da3d

651. [Done] README.md repeats the API lists the docs site has [11-10-2026] Nr 607 647da3d

652. [Done] A node48 lower bound went into the wrong child; DROP left paths [02-11-2026] Nr 759 fa5d3aa

653. [Done] A learner on a slow disk is made a voter [12-10-2026] Nr 610 15eb50b

654. [Done] TestClusterSlowHeartbeat allows for how slow a 1000ms disk is under TSan [13-10-2026] Nr 612 aff4c22

655. [Done] barchdtest.py's stop() throws barchd's output away [13-10-2026] Nr 613 8fcd659

656. [Done] The other tests' stop helpers say nothing useful when barchd doesn't stop [13-10-2026] Nr 614 8fcd659

657. [Done] TestSaveFreeze's latency limit fails on a fast machine [13-10-2026] Nr 615 49695ff

658. [Done] .gitignore doesn't exclude __pycache__/ [13-10-2026] Nr 616 49695ff

659. [Done] The docs site has an article on running a barchd cluster [13-10-2026] Nr 617 8c04b59

660. [Done] A read in space:CMD form follows the cluster's read rules [14-10-2026] Nr 619 8c04b59

661. [Done] incrInt32ByAt / incrInt64ByAt and space_namecall prefix bins [13-10-2026] Nr 618 8c04b59

662. [Done] In-place writes to an existing key are replicated [14-10-2026] Nr 620 c77fb2e

663. [Done] Every write to a replicated space is replicated or refused, and the list is known [14-10-2026] Nr 621 c77fb2e

664. [Done] TestClusterWrites follows an UNKNOWN write instead of stopping [14-10-2026] Nr 622 c4619ba

665. [Done] A batch Raft entry that lands whole: FS, GRAPH, DIR, LOADFS, LOADKEYS replicated [14-10-2026] Nr 623 5bf2f62

666. [Done] A batch across the groups of a split space is rolled forward, and lands whole [16-10-2026] Nr 643 5bf2f62

667. [Done] An install's side effects on every member; a run from the log is the same code and rights everywhere [15-10-2026] Nr 628 5bf2f62

668. [Done] CLUSTER DIGEST counts hash, list and ordered set contents [14-10-2026] Nr 624 5bf2f62

669. [Done] A log entry that carries a command every member runs: KSOPTIONS, KSPACE OPTION SET, TRAIN, DICTIONARY SET, COMPRESS, DECOMPRESS, INDEX [14-10-2026] Nr 625 5bf2f62

670. [Done] KSPACE MERGE, DEPENDS, RELEASE and DROP replicated by the space they name [15-10-2026] Nr 629 5bf2f62

671. Transactions across a cluster, with write intents - a series. Asked on 14-10-2026
   as multi-master replication; on 17-10-2026 the user framed it as intents ("a lock
   that's physically written to the raft consensus to say you intend to write"), with
   different nodes owning different groups of a space, and said to make it a series
   that takes in the transaction TODOs.

   What it means here. A space split over several groups already has several masters:
   each group has its own leader, and a key's writes go through its group's leader.
   What's missing is a transaction over keys in several groups: today a batch across
   groups lands whole (TODO 666) but with no isolation, and nothing reads then writes
   in one unit. With intents, any node can run a transaction:
     1. a transaction record goes in one group, PENDING;
     2. each key gets an intent, a provisional value tagged with the transaction's id,
        through its own group's Raft log;
     3. the record flips to COMMITTED in one Raft write, which is the commit;
     4. intents are resolved into plain values afterwards.
   A reader or writer that meets an intent looks the record up: committed, it uses the
   value; aborted, it drops it; pending, it waits or pushes. The same API covers one
   group, a split space, and (TODO 450) a space with no Raft.

   Not a goal: writes on the minority side of a partition. An intent is a Raft write,
   so a side without a majority can't commit. Merging writes made on both sides
   (last-writer-wins, CRDT counters) is another design, not taken up here.

   The series, in order:
   - 692: the design written down, with the open choices for the user.
   - 693: intents and a record in one group, writes only.
   - 694: across a split space's groups, and what replaces 666's batch.
   - 695: reads in a transaction, and conflicts (isolation level).
   - 696: waiting, pushing and deadlock.
   - 450: the same API on a space with no Raft (its overlay design, or local intents).
   - 697: MULTI/EXEC and stored functions on transactions.

   Settled when the series is done: two clients on different nodes run overlapping
   transactions over keys in several groups, readers never see part of one, a
   coordinator killed part way leaves its transaction committed or aborted everywhere,
   and every member's digest is the same.

672. [Done] A stored function says whether it writes, and a replicated space routes it by that [14-10-2026] Nr 626 5bf2f62

673. [Done] A stored function that may write runs from the log on every member [14-10-2026] Nr 627 5bf2f62

674. [Done] A key-by-key copy takes the sender's keys at one point, so it holds whole runs [16-10-2026] Nr 646 5bf2f62

675. [Done] NuRaft's shutdown no longer races an append restarting the election timer [16-10-2026] Nr 647 5bf2f62

676. [Done] Users in a cluster are the cluster's, changed through its log [16-10-2026] Nr 642 5bf2f62

677. [Done] Transactions in a replicated space: every member marks and goes back at the same place in the log [15-10-2026] Nr 630 5bf2f62

678. [Done] A space saved during a transaction loads again, as at BEGIN [15-10-2026] Nr 631 5bf2f62

679. [Done] ROLLBACK rebuilds the hash index from the restored leaves, unordered spaces included [15-10-2026] Nr 632 5bf2f62

680. [Done] FLUSHALL and CLEARALL clear replicated spaces through their groups [15-10-2026] Nr 633 5bf2f62

681. [Done] The bulk loads in a replicated space: LOAD and RETRIEVE copied from the leader, IMPORT replicated, batches bounded [15-10-2026] Nr 634 5bf2f62

682. [Done] A queue on a replicated space keeps its messages in the space's log [15-10-2026] Nr 635 5bf2f62

683. [Done] FUNCTIONS in a cluster: each sync writes the replicated spaces its node leads [16-10-2026] Nr 636 5bf2f62

684. [Done] A primary's stream into a replicated space goes in its log, through the leader [16-10-2026] Nr 637 5bf2f62

685. [Done] A foreign source on a replicated space: cached misses and the fake source go through the log [16-10-2026] Nr 638 5bf2f62

686. [Done] A primary's plain commands: no stored function calls, and misses named with their space [16-10-2026] Nr 640 5bf2f62

687. [Done] HTTP on a replicated space: each node's web server, writes sent to the leader's [16-10-2026] Nr 639 5bf2f62

688. [Done] Bare KSPACE is class server: no write command is local [16-10-2026] Nr 641 5bf2f62

689. [Done] A logged command in a split space lands as one batch across its groups [16-10-2026] Nr 644 5bf2f62

690. [Done] Whole-space commands in a split space go group by group [16-10-2026] Nr 645 5bf2f62

691. [Done] A member back from a rebuild catches up: not seen again, with a test that looks for it [16-10-2026] Nr 648 5bf2f62

692. [Done] The transaction design is written down, and its choices made [17-10-2026] Nr 649 5bf2f62

693. [Done] Transactions in one group, writes only [17-10-2026] Nr 650 0a39038

694. [Done] Transactions across a split space's groups [17-10-2026] Nr 651 0a39038

695. [Done] Reads in a transaction, and conflicts [17-10-2026] Nr 652 0a39038

696. [Done] Waiting, pushing and deadlock [17-10-2026] Nr 653 0a39038

697. [Done] MULTI/EXEC and stored functions on transactions [20-10-2026] Nr 663 1a41df6

698. Reads that skip a transaction's gate - found in 693. `key_space::tx_gate` is held
   by read commands sent through `rpc_caller`, so they see a commit whole or not at
   all. A Luau function's own reads of the store, and the HTTP handlers' reads, don't
   go through there, so they could see part of a commit. Settled when each of those
   paths takes the gate (or is shown not to need it), with a reader in a function
   and one over HTTP added to TestClusterTx that never see a mix.

699. Plain writes to keys a transaction holds - found in 694. A SET outside a
   transaction, to a key a prepared transaction has an intent on, isn't stopped: it
   lands, and the transaction's commit then writes over it. Every member does the same,
   in log order, so they agree, but the plain write is lost, which is the kind of lost
   update the series is meant to stop. Settled when such a write either waits for the
   transaction or is refused, decided the same way on every member, with a test that
   writes a held key during the prepare-to-commit window.
   Deadlock rule, agreed 19-10-2026: a plain write must never wait for a transaction
   while holding a shard latch, since the transaction's commit needs that latch to make
   its writes. It answers TXCONFLICT or TRYAGAIN at once, or lets the latch go before it
   waits and checks again after (as TODO 632's narrowed writes let it go during a Raft
   commit). Transactions themselves need no deadlock detection while a group's prepare
   takes all its locks or none and every transaction prepares its groups lowest first.

700. Rename the space savepoint commands, and make BEGIN/COMMIT/ROLLBACK the client
   transaction's - low priority, asked for on 17-10-2026. Today BEGIN, COMMIT and
   ROLLBACK mark, keep and go back to a copy-on-write mark over a whole space, with
   every client's writes in it (TODO 677). Rename those to something like STARTCOW,
   MERGECOW and REVCOW, then make BEGIN, COMMIT and ROLLBACK aliases for BEGINTX,
   COMMITTX and a ROLLBACKTX (today's ABORTTX, so that gets the new name or an alias
   too). Open: the final names; whether the old names keep working for a while, and
   what they do when they're aliases (they change meaning, so a script written for
   the space mark would now run a transaction); docs, tests and Luau callers that
   use the old names (TestClusterTransactions, TestTxRestart, CLUSTERING.md). Settled
   when the new names are in, BEGIN/COMMIT/ROLLBACK run a client transaction, and the
   tests for both pass under their new names.

701. [Done] Transactions over a version stack of temporary key spaces [20-10-2026] Nr 666 1a41df6

702. [Done] Walks and writes through a dependent space, and a transaction's overlay on one [17-10-2026] Nr 655 0a39038

703. [Done] A range read over ordered shards holds only the shards it reads [21-10-2026] Nr 669 1a41df6

704. [Done] Say why LOCK and UNLOCK aren't taken in a transaction [19-10-2026] Nr 656 1a41df6

705. [Done] A script's transaction is its connection's [19-10-2026] Nr 657 1a41df6

706. [Done] Statistics for transactions [19-10-2026] Nr 658 1a41df6

707. [Done] A script's barch.store goes through the session's transaction [19-10-2026] Nr 659 1a41df6

708. [Done] The rest of TODO 697's group 1 [20-10-2026] Nr 660 1a41df6

709. [Done] TODO 697's group 2, a transaction for a run with no client session [20-10-2026] Nr 661 1a41df6

710. [Done] MULTI/EXEC as a transaction [20-10-2026] Nr 662 1a41df6

711. [Done] What a transaction's overlay costs to build [20-10-2026] Nr 664 1a41df6

712. [Done] RANGE in a key_split space had two orders [20-10-2026] Nr 665 1a41df6

713. [Done] A script's container kind and member reads through a transaction's overlay [21-10-2026] Nr 667 1a41df6

714. [Done] A lock-order inversion between COMMITTX and USE [21-10-2026] Nr 668 1a41df6

715. [Done] DEPENDS refuses a range sharded space [21-10-2026] Nr 670 1a41df6

716. [Done] DEPENDS works over two range sharded spaces [21-10-2026] Nr 672 812c519

717. [Done] The key spaces page had DEPENDS, RELEASE and SPACES wrong [21-10-2026] Nr 671 812c519

718. [Done] MERGE puts each key where the target routes it [21-10-2026] Nr 673 812c519

719. [Done] Pessimistic transactions, BEGINTX PESSIMISTIC, without Raft [21-10-2026] Nr 675 ce5a26f

720. [Done] Open transactions listed in INFO transactions [21-10-2026] Nr 674 ce5a26f

721. [Done] A lock wait that doesn't block its I/O thread [22-10-2026] Nr 676 ce5a26f

722. [Done] A parked transaction listed with its command [22-10-2026] Nr 677 ce5a26f

723. [Done] INFO transactions waiting [22-10-2026] Nr 678 ce5a26f

724. [Done] Deadlock detection for pessimistic transactions [22-10-2026] Nr 679 ce5a26f

725. [Done] Workload tests for pessimistic transactions [22-10-2026] Nr 680 ce5a26f

726. [Done] A re-parked waiter armed its timer after registering [22-10-2026] Nr 681 ce5a26f

727. [Done] Transaction examples [22-10-2026] Nr 682 ce5a26f

728. [Done] A woken lock waiter that parked on another key lost the next wake [22-10-2026] Nr 683 ce5a26f

729. [Done] GETFORUPDATE and MGETFORUPDATE [22-10-2026] Nr 684 ce5a26f

730. [Done] Luau transaction examples [22-10-2026] Nr 685 ce5a26f

731. [Done] A stored function's lock wait parks instead of blocking its thread [22-10-2026] Nr 687 ce5a26f

732. [Done] Luau transaction interface: barch.tx, barch.store locks, get(k, true) [22-10-2026] Nr 686 ce5a26f

733. [Done] TestTxRunScope's stats() helper chokes on an open transaction [22-10-2026] Nr 688 ce5a26f

734. [Done] CI on 09a177f fails on every pipeline [22-10-2026] Nr 689 09a177f

735. [Done] The cluster tests fail under `ctest -L cluster -j4` [22-10-2026] Nr 690 3305a12

736. [Done] The transaction examples keep their numbers as int64s [23-10-2026] Nr 693 3305a12

737. [Done] setBufferAt and the int helpers work inside a transaction [22-10-2026] Nr 692 3305a12

738. [Done] A multi-field write is one Raft log entry, read whole on followers [22-10-2026] Nr 691 3305a12

739. [Done] CI failures on 12d79c3 [23-10-2026] Nr 694 12d79c3
740. [Done] The Ubuntu CI jobs never built barchd, so the barchd tests skipped there [23-10-2026] Nr 695 12d79c3

741. [Done] A latch that times out now dumps every thread, naming who holds it [23-10-2026] Nr 696 12d79c3

742. [Done] TestClusterMany's compaction check no longer races slow writers [23-10-2026] Nr 697 12d79c3

743. [Done] CALLF timing out inside barch.tx.run left the connection in a transaction [23-10-2026] Nr 698 5de2df5

744. [Done] A dependency or repository cloned from a path no longer races the source's git maintenance [23-10-2026] Nr 699 12d79c3

745. [Done] INFO transactions keeps a parked CALLF listed as running [24-10-2026] Nr 700 12d79c3

746. Windows CI no longer links: MSYS2's mingw-w64-ucrt-x86_64-crt went from
     14.0.0.r495 to r532, and libmingwex.a's fesetenv.c now wants
     `__mingw_fe_dfl_env`, which nothing defines (failed on 0ec9565 and bb2f928;
     gcc 16.2.0-6 and binutils 2.47-4 unchanged). Asked: pin crt and headers back to
     r495 in .github/workflows/windows.yml. Settled when the Windows job links and its
     tests pass again with the pin, and the pin says when to drop it.

747. [Done] TestRangeLock churns until a boundary moves [24-10-2026] Nr 701 12d79c3

748. [Done] TestTxUse crawled on CI: a maintenance thread per space [25-10-2026] Nr 716 6259d2f

749. [Done] Range locks for pessimistic transactions [24-10-2026] Nr 702 12d79c3

750. [Done] GRAPH in transactions [24-10-2026] Nr 703 12d79c3

751. [Done] GRAPH transactions in Raft spaces [24-10-2026] Nr 704 12d79c3

752. [Done] A follower's BEGINTX saw half of an MSET: settled() waited on walks2 [24-10-2026] Nr 705 97694f0

753. [Done] TestClusterTxWalk waits on the wrong group for walks [24-10-2026] Nr 710 4fabb39

754. [Done] Profile the 10x per-call cost inside transactions [24-10-2026] Nr 708 12d79c3

755. [Done] Read log without its own copy of each key [24-10-2026] Nr 709 12d79c3

756. [Done] One code path for GRAPH and barch.graph [24-10-2026] Nr 706 12d79c3

757. [Done] One transaction helper for RPC and barch.store [24-10-2026] Nr 707 12d79c3

758. [Done] barch.tx.run can leave its transaction open after a timeout [24-10-2026] Nr 711 6b64f80

759. [Done] TestTxSnapshot lost INCR was a transaction giving up [24-10-2026] Nr 712 6b64f80

760. [Done] A `\1` byte cut plain keys short in KEYS and RANGE [24-10-2026] Nr 713 c3ceee1

761. [Done] barch.uuid(), an ordered UUIDv7 for Luau [24-10-2026] Nr 714 c3ceee1

762. A `\1` inside a part of a key with spaces makes two keys the same one. Found
   closing 760: `SET "x a\1\3b" one` then `GET "x a b"` answers `one`, and KEYS gives
   `x a b`. Each part is stored as `03 bytes 01`, so a part holding `01 03` reads as two
   parts. It can't be fixed in `composite::build_key` itself, because the range bounds
   (`comp_bound` in key_range.cpp) build `"k\1"` through it and need the 1 to land as a
   boundary. A container name with `\1\3` didn't collide in the one check made (`HSET
   "h\1\3i"` left `h i` empty), so which paths are hit isn't known yet. Needs a call
   from the author: refuse a 1 in a part at input, or escape it. Settled when the choice
   is made, every path that builds a multi-part key from client bytes does it, and a
   test shows `x a\1\3b` and `x a b` stay apart (or the first is refused).

763. [Done] barch.time(), and both it and barch.uuid() the same on every Raft member [24-10-2026] Nr 715 c3ceee1

764. [Done] barch.store.rangeValues, a range with its values [26-10-2026] Nr 717 89c0ee1

765. [Done] Counts and offsets inside a transaction without the walk [26-10-2026] Nr 719 89c0ee1

766. [Done] barch.tx.savepoint, a transaction's writes taken back when fn raises [26-10-2026] Nr 720 89c0ee1

767. [Done] The background compressor broke stored functions [26-10-2026] Nr 718 89c0ee1

768. [Done] SETEX, PSETEX and GETSET kept the deadline a key already had [26-10-2026] Nr 721 89c0ee1

769. [Done] barch.store.set drops a key's deadline, as SET does [26-10-2026] Nr 722 89c0ee1

770. [Done] One search for an offset in a transaction, and a timing check that compares like with like [27-10-2026] Nr 723 89c0ee1

771. [Done] Transactions on a range sharded space [27-10-2026] Nr 724 89c0ee1

772. [Done] A space ROLLBACK under an open transaction conflicts [27-10-2026] Nr 725 89c0ee1

773. [Done] A commit no longer costs a space's worth of shards [28-10-2026] Nr 726 a3be9ff

774. [Done] Group commits tried; commits hold their space's gate for half as long [28-10-2026] Nr 727 a3be9ff

775. [Done] Commits on different shards at once, and one sync for several [28-10-2026] Nr 728 a3be9ff

776. Pessimistic commits don't share their syncs. Found with memtier, one SET per
   transaction (`BEGINTX PESSIMISTIC`, `SET`, `COMMITTX`), 17 shards, 1M random keys,
   `--random-data --distinct-client-seed`. With the change log on and fsync turned into
   nothing, pessimistic runs one sync per commit (about 30k syncs a second for 30k
   commits), while optimistic shares each sync between about two. Under timer it's 680 /
   627 / 626 commits a second at 8 / 32 / 64 connections, about 3 a sync, against 890 /
   1036 / 1512 optimistic at 4 to 7 a sync. Both go through `commit_here`, with the same
   shards held and the gate in commit mode, so it isn't a lock on the whole space.
   Unknown: what differs. Maybe the commit's key locks, which are let go only after the
   answer, or something in how its writes reach the log. Settled when the cause is found,
   and either pessimistic shares syncs like optimistic under the same load, or the reason
   it can't is written down.

777. A transaction of one SET stops at about 32k to 40k commits a second with cores
   idle. Same memtier run as 776, no change log: plain SETs do 278k / 327k / 327k at 8 /
   32 / 64 connections, optimistic transactions 36k / 36k / 40k and pessimistic 32k flat,
   with about 6 of 16 cores busy. A perf profile was flat, and stack samples showed
   commits mostly running, only now and then waiting at a shard latch. Guesses, none
   checked: the 8 io threads the connections share, a cost per transactional command
   (three commands a transaction, so about 80 us each per thread), or something serial
   like the space's single key lock table mutex (pessimistic) or `std::random_device` per
   commit. Settled when it's known where the time goes, and either it grows with
   connections or the limit is explained.
   Found 28-10-2026 with SETINTX (DONE 729): the random_device per commit was most of
   it. rdseed kept failing and retrying under load, 12-25% of barchd's CPU. With a per
   thread generator it's 87k-99k optimistic and 96k-127k pessimistic, growing with
   connections, at about 7 cores. Still open: the ~55 us a transaction still costs over
   a plain SET, spread over BEGINTX, commit_here, overlay_writes and three scratch
   spaces a transaction (about 15%), and rerunning TODO 775's benchmark, which had the
   random_device in it.
   The scratch spaces, 28-10-2026: a scratch container now takes its space at its first
   write (src/scratch_container.cpp), and a commit keeps its writes in memory up to 64
   and 1 MB (`near_records` in src/cluster_api.cpp, which the before images use too).
   A one SET, read only or aborted transaction takes none, a 100 write commit two rather
   than four. SETINTX went 70 -> 52 us a transaction (96k -> 117k at 32 connections),
   pessimistic 60 -> 41 us (127k -> 179k). Tests: scratchcontainertest's "taken when
   first written" and TestTxThroughput's zero checks, both failing on the old code.
   Release short set 112/112, tx/scratch-user tests 52/52; TSan cluster tree tx and
   cluster tx tests 52/52 and its short set 160/160 at -j2, with no reports (at -j4
   four timing tests failed, and passed run alone). Docs in TRANSACTIONS.md. Still open: the
   ~38 us left over a plain SET, and the TODO 775 rerun.
   The overlay pool, 28-10-2026: one lock a space, taken four times a transaction by all
   eight server threads, was about 8% of pessimistic CPU in futex waits. Now eight lanes
   with a lock each (`overlay_lane` in src/key_space.h), a thread's own lane first and then
   the others, with the count and bytes bounds in atomics for all lanes. And an overlay
   skips the cycle walks in `depends`, which copied the origin's shard pointers from every
   thread. New `tx_overlays_made` in INFO transactions; TestTxReuse checks with it that
   turns, eight at once and seventy at once reuse what's kept (a lane only version failed
   the turns check, 7 made). Pessimistic 41 -> 36 us a transaction (179k -> 212k at 32
   connections), optimistic 52 -> 50 us (117k -> 122k). Release short set 112/112,
   tx/scratch-user tests 52/52. Every 64th mincore instead of 16th was tried, within
   noise, and taken out. TSan (scale 0.05): the tx set 57/57, the short set 159/160. The
   one that failed, TestAotRequire, missed its 400ms deadline under load and passed on its
   own. TestTxReuse by hand left no reports. The barchd logs of TestTxGates, TestTxLog,
   TestTxLocal and TestTxSetInTx do have lock-order-inversion reports, all one pair:
   replay holds the change log's `mut` while it takes a shard latch (key_space.cpp:1727,
   :1758), and commits and log appends take `mut` under a shard latch (aof_log.cpp:102,
   199, 227). Both orders are in HEAD and go back to the 26-09 release, so this isn't the
   pool. Replay only runs in the constructor, before `get_keyspace` publishes the space,
   so nothing else can hold those locks then. That makes it a false alarm, not a deadlock,
   but nothing quiets it yet. Still open: the commit gate (optimistic), the TODO 775 rerun.
   A Luau `barch.tx.run` of one `store.set` through CALLF, measured the same day: 55-61 us
   pessimistic (99k-137k), 67-69 us optimistic, about 15 us over SETINTX of either kind,
   where a plain Luau `store.set` is 3 us over SET. Most of the gap is the `store.set`
   write path in a transaction (about 10 us against SET's 3).

778. [Done] SETINTX, and what a transaction costs one SET [28-10-2026] Nr 729 a3be9ff

779. [Done] A change log replays without its lock, no TSan lock-order cycle [28-10-2026] Nr 730 878ddbd

780. [Done] glob's stop flag through a chain is atomic [28-10-2026] Nr 731 878ddbd

781. [Done] TestClusterReplApply asks again while a rejoined member says not now [28-10-2026] Nr 732 d1b266b

782. [Done] A stopped leader's lease counts from when it sent, not when answered [28-10-2026] Nr 733 d1b266b

783. [Done] `near()` renamed, since windows.h makes it nothing [29-10-2026] Nr 734 3a5d57b

784. [Done] TestClusterSlowHeartbeat reads `seen` on a follower, not through the leader's lease [29-10-2026] Nr 735 3a5d57b

785. [Done] Leader reads the lease doesn't cover wait for a read index [29-10-2026] Nr 736 6bfb684

786. [Done] CLUSTER INIT and JOIN can be tried again after the cluster group fails to start [29-10-2026] Nr 737 6bfb684

787. [Done] A group's stop waits for NuRaft calls in flight [29-10-2026] Nr 738 6bfb684

788. [Done] The function sync poller's wait rounds up, so it doesn't sleep a minute [29-10-2026] Nr 739 6bfb684

789. [Done] A lost forwarded commit answers UNKNOWN; TxWalk takes the honest answers [29-10-2026] Nr 740 6bfb684

790. [Done] Every forwarded write that loses its answer says UNKNOWN [29-10-2026] Nr 741 6bfb684

791. [Done] A member coming back opens its spaces with the cluster's shard count [29-10-2026] Nr 742 6bfb684

792. [Done] A member that was down when a space was replicated opens it with the cluster's shard count [29-10-2026] Nr 743 6bfb684

793. [Done] A member that's down no longer keeps the others out of a new group [29-10-2026] Nr 744 6bfb684

794. [Done] Membership changes no longer stall the cluster's tick thread [29-10-2026] Nr 745 6bfb684

795. [Done] Cluster tick waits on the cluster group's heartbeats [29-10-2026] Nr 746 6bfb684

796. [Done] Split-space reads under the write latch are checked, and type checks don't need both groups [30-10-2026] Nr 747 6bfb684

797. [Done] Test port defaults stay below 32768, and CLUSTER JOIN waits out a promotion [30-10-2026] Nr 748 6bfb684

798. [Done] TestClusterSplitWhole survives a handover at BEGIN and a late queue declaration [30-10-2026] Nr 749 6bfb684

799. [Done] The pyd's exit hook stops the maintenance pool's threads, which unhangs Windows CI [30-10-2026] Nr 750 297e4f3

800. [Done] TestTxGates checks who's held and who waits, not timings [31-10-2026] Nr 754 82d934a
801. [Done] TestTxFunctionPark primes TSan's first suppressed report before timing [31-10-2026] Nr 751 5bc78ad

802. [Done] Hookless native calls stay stoppable; info memory checks the arena [31-10-2026] Nr 755 8ec80f3
803. [Done] CI ran only the most failing tests, then all came back in batches [02-11-2026] Nr 760 93f20f6

804. [Done] TestClusterLiveness checks the copying member answers, not the term [31-10-2026] Nr 752 c499604

805. [Done] Tests check events, not the clock, proven under jitter [31-10-2026] Nr 753 c499604

806. [Done] Test hold file lines drop a trailing \r, so Windows matches keys [01-11-2026] Nr 756 9dc5a02

807. [Done] TestTxThroughput checks layer shards made, not a speed ratio [01-11-2026] Nr 757 5f0a81c

808. [Done] A repeated snapshot object no longer starts a second copy [01-11-2026] Nr 758 570fd21

809. [Done] A Luau function reads the clock for its deadline at one interrupt in 64 [02-11-2026] Nr 762 7845e77

810. [Done] barch.store.looseCount, a count that stays out of the transaction [02-11-2026] Nr 761 7845e77

811. [Done] Address resolution keeps its error logging out of line [03-11-2026] Nr 763 7845e77

812. [Done] The use after free check is a startup option, off by default [03-11-2026] Nr 764 7845e77

813. [Done] TestClusterLease holds its moments with files, not sleeps [03-11-2026] Nr 765 7845e77

814. [Done] A follower NuRaft calls isolated no longer aborts barchd [03-11-2026] Nr 766 7845e77

815. [Done] TestClusterLease counts rounds under 700 ms jitter [03-11-2026] Nr 767 7845e77

816. [Done] barch.vec native vector kernels for lent [03-11-2026] Nr 768 7845e77

817. [Done] Faster str filter and str grouper in barch.vec [03-11-2026] Nr 769 7845e77

818. [Done] i16 kind in barch.vec filter, filterIn, fold and grouper [03-11-2026] Nr 770 2096366

819. [Done] Design stored WASM functions like the Luau ones [04-11-2026] Nr 771 d7dace6

820. [Done] WASM functions phase 1 [04-11-2026] Nr 772 d7dace6

821. [Done] WASM functions phase 2: slices and the deadline [04-11-2026] Nr 773 d7dace6

822. [Done] WASM functions phase 2: parking, transactions, walks, spaces, clock, header [04-11-2026] Nr 774 d7dace6

823. [Done] WASM functions phase 3: log runs, transports, locked regions, .wasm loading [04-11-2026] Nr 775 d7dace6

824. [Done] Freed arena memory goes back with MADV_DONTNEED in the maintenance sweeps [04-11-2026] Nr 776 d7dace6

825. [Done] CI failures after 4b39a29: Windows TestMadvise, KEYS in a tx stalled behind a writer [04-11-2026] Nr 777 4b39a29

826. [Done] Prefetch the probe leaves in one hash find [04-11-2026] Nr 778 3ae8225

827. [Done] MGET batched by shard [04-11-2026] Nr 779 3ae8225

828. [Done] String writes lost with ordered_keys off [04-11-2026] Nr 780 3ae8225

829. Lists and hashes with ordered_keys off. Found while working TODO 828: on a
     barchd started with `-c ordered_keys=no`, `RPUSH l1 a b` then `LRANGE l1
     0 -1` answers empty and LLEN 0. `HSET h1 f v` then `HGET h1 f` answers
     nil. ZADD and ZRANGE work. A hash mode search() looks only in the hash,
     and container entries need the ART for ranges. Unknown: whether
     containers are meant to work with ordered_keys off at all, or should be
     refused there. Settled by deciding that, then a test for each container
     type with ordered_keys off.

830. [Done] TestClusterSlowHeartbeat checks appends waiting at once, not stop time [04-11-2026] Nr 781 3ae8225

831. [Done] Windows runner skips TestWasmFunctions when the build has no WASM [04-11-2026] Nr 782 c39b8cb

832. [Done] WASM functions on Windows: WAMR, Windows fibers, os_mprotect fix [05-11-2026] Nr 783 cd518b7

833. [Done] WASM functions in the Windows CI [05-11-2026] Nr 787 2cdcc48

834. [Done] The "Stored WASM Functions" docs section [05-11-2026] Nr 784 cd518b7

835. [Done] WASM functions built and tested in the Linux CI [05-11-2026] Nr 785 cd518b7

836. [Done] Function overtime past the deadline [05-11-2026] Nr 786 cd518b7

837. [Done] Builds for Arch Linux and Fedora [06-11-2026] Nr 788 a1aea4a

838. [Done] Arch and Fedora badges in README.md [07-11-2026] Nr 789 e48697e

839. [Done] oh::unordered_set skips compares with an 8-bit hash tag [07-11-2026] Nr 790 402d00f

840. [Done] Merge oh tags and keys into cache-line groups: slower, reverted [07-11-2026] Nr 791 402d00f

841. [Done] Shard constructors copied the tree root from itself [07-11-2026] Nr 792 402d00f

842. [Done] Shared atomics on every GET and SET [07-11-2026] Nr 793 402d00f

843. [Done] SET probed three shards for a container on every new key [07-11-2026] Nr 794 402d00f

844. [Done] Prefetching across a pipeline was slower; reverted [08-11-2026] Nr 795 e9f487a

845. [Done] Request path cost twice pogocache's per GET, outside the store [08-11-2026] Nr 796 e9f487a

846. [Done] Small fixed costs left on the request path after TODO 845 [08-11-2026] Nr 797 781f551

847. [Done] CONFIG SET eviction_policy deadlocked against a defrag pass [08-11-2026] Nr 798 781f551

848. [Done] A GET routed its key twice [08-11-2026] Nr 799 7ef81f0

849. [Done] A GET still hashed its key twice: kept, no measured gain [09-11-2026] Nr 802 267c9ad

850. [Done] Pipelined GETs each wait on their own cache misses: tried, slower, reverted [08-11-2026] Nr 800 7ef81f0

851. [Done] Run a pipeline of plain GETs as one batch [09-11-2026] Nr 801 7ef81f0

852. [Done] The ordered fill runs at half the unordered rate [09-11-2026] Nr 803 267c9ad

853. [Done] The hash-mode fill runs 4.4 M SET/s, low beside 7-8 M for the mix [09-11-2026] Nr 804 267c9ad

854. [Done] GET-only on a prefilled hash-mode space runs about 8 M/s [10-11-2026] Nr 805 143efcb

855. [Done] About a quarter of barchd's cycles on random GET-only are in the kernel [10-11-2026] Nr 806 456937f

856. [Done] Two START bugs, found in passing on TODO 855 [10-11-2026] Nr 807 456937f

857. [Done] DBSIZE raced the rebalancer on range spaces [10-11-2026] Nr 812 09cf6c6

858. [Done] Asio short-read patch dropped [10-11-2026] Nr 808 456937f
859. [Done] TLS sessions in CLIENT LIST [10-11-2026] Nr 809 5b73f36

860. [Done] Data race on shard::transacted, CI cluster TSan [10-11-2026] Nr 810 5b73f36

861. [Done] TestRangeDepends read a layout while it moved [10-11-2026] Nr 811 5b73f36

862. [Done] SPACES, SIZEALL, INFO keys raced the rebalancer [10-11-2026] Nr 813 09cf6c6

863. [Done] public:z typo broke every CI build [10-11-2026] Nr 815 73785ff

864. Low priority, asked for on 10-11-2026. Benchmarks are 1-3% slower around
     bc7b57f. The user's guess is the `let_go` atomic in resp_session. Not checked:
     let_go is only stored on error paths (a protocol error, a stalled write, a
     failed TLS handshake since DONE 809), and it has been there since September.
     The other changes in 5b73f36..73785ff are TLS sessions in the registry
     (DONE 809), `shard::transacted` made atomic (DONE 810, read by transaction
     commands only), and the count commands (DONE 812, 813). Settled by the same
     benchmark run on 5b73f36, 09cf6c6 and 73785ff, enough times to see past the
     noise, and the change that costs it named.

865. [Done] Hash-mode fill paid for locks and counters [10-11-2026] Nr 814 73785ff

866. [Done] Two test checks depended on timing [10-11-2026] Nr 816 73785ff

867. [Done] try_lock fast path for the shard write lock [10-11-2026] Nr 817 583474f

868. [Done] logical_allocated batched per thread, prefetch for new pages [10-11-2026] Nr 818 583474f

869. [Done] A deadlock's victim took its shared lock back before the survivor upgraded [11-11-2026] Nr 827 2d70177

870. [Done] Glob perf ceiling not checked on a coverage build [11-11-2026] Nr 819 e3bb82f

871. [Done] One SETF killed barchd through a service() read [11-11-2026] Nr 820 55aaa86

872. [Done] A raising return skipped finish_job [11-11-2026] Nr 821 55aaa86

873. [Done] A raise out of a call's slice freed the job [11-11-2026] Nr 822 55aaa86

874. [Done] A timed out CALLF freed its session while its job ran [11-11-2026] Nr 823 55aaa86

875. [Done] A slice inside a script's coroutine yielded that coroutine [11-11-2026] Nr 824 55aaa86

876. [Done] nk matrix index math wrapped in int [11-11-2026] Nr 825 55aaa86

877. [Done] Hardening pass on luau_driver.cpp: five items [11-11-2026] Nr 826 55aaa86

878. [Done] A parked RESP command answered twice when its timeout and a wake met [11-11-2026] Nr 828 2d70177

879. [Done] Blocking pops: a push in the park gap was lost, and a woken waiter answered nil [11-11-2026] Nr 829 2d70177

880. [Done] A batch's blocking command parked on a worker thread [11-11-2026] Nr 830 2d70177

881. [Done] COMMITTX answered OK after a failed sync [11-11-2026] Nr 831 2d70177

882. [Done] Shard owns its space's versions and locks [12-11-2026] Nr 832 2d70177

883. [Done] Wake touches the park timer only on the connection's thread [12-11-2026] Nr 833 2d70177

884. [Done] First transaction's ungated window written down, left open [12-11-2026] Nr 834 2d70177

885. [Done] Leaf flags through atomic_ref, leaf trivially copyable [12-11-2026] Nr 835 2d70177

886. [Done] Eviction saves a before-image for open snapshots [12-11-2026] Nr 836 2d70177

887. [Done] storage_release move-assign deleted, read_lock_t lets go first [12-11-2026] Nr 837 2d70177

888. [Done] Deferred wakes dedupe by owner, not address [12-11-2026] Nr 838 2d70177

889. [Done] Read check hash stays unkeyed, collision harm bounded [12-11-2026] Nr 839 2d70177

890. [Done] Kept deadline tested, type change matches Redis [12-11-2026] Nr 840 2d70177

891. [Done] DEL of a list takes its header [12-11-2026] Nr 841 2d70177

892. [Done] CI on 6cace5d: two test bugs, TSan logs kept [12-11-2026] Nr 842 6cace5d

893. [Done] Volatile eviction policies take only keys with an expiry [12-11-2026] Nr 843 6cace5d

894. [Done] barch.uuid text from a hex table, not snprintf [12-11-2026] Nr 844 89813d6

895. TestClusterSplitLive ended with members holding different copies (DONE 767). Seen
   once under `ctest -L cluster -j6` on 03-11-2026. Every acknowledged write was there.
   The digests still differed after 60 s and again after a restart. 2 writes said
   UNKNOWN during the splits. The 134 s run time is two 60 s digest waits on top of a
   normal 14 s run, so the run wasn't slow. The logs are lost. Asked: check it.
   Checked on 12-11-2026, HEAD 89813d6: no repro in 76 runs. 48 ran six side by side,
   20 ran under 300 ms Raft jitter with up to 14 UNKNOWN writes each, and 8 were full
   `ctest -L cluster -j6` runs (74 of 74 each time). Every refusal the writers saw can be
   retried: shard moving, no quorum in the lease, new leader still applying, UNKNOWN.
   Unsettled: what diverged. The test only compares a key count and a checksum, so a
   failure names no key. Settled by a failure that shows the keys that differ, then a
   deterministic test that fails on the old code.

896. [Done] Fill: spin before shard write lock sleeps, no cleared array per SET [12-11-2026] Nr 845 b7cd80c

897. [Done] TestVolatileEvict: ballast keeps the memory count over the limit [12-11-2026] Nr 846 b7cd80c

898. [Done] SET inserts into the slot its lookup found [13-11-2026] Nr 847 45362eb

899. [Done] Pipelined SETs warm their hash set lines ahead [13-11-2026] Nr 848 45362eb

900. [Done] TestPermIndex lost its space when redis-py retried a slow command [21-11-2026] Nr 903 004e31b

901. [Done] Websocket transport kind for Luau and WASM [14-11-2026] Nr 849 a352a56

902. [Done] Websocket routes in a Raft space [14-11-2026] Nr 850 a352a56

903. [Done] Failed-load shard took rebalanced keys and lost them [14-11-2026] Nr 851 feafdd4

904. [Done] One failed shard load fails the whole space [14-11-2026] Nr 852 e554e93

905. [Done] Bounded memory for text_range over both regions [14-11-2026] Nr 853 f1ee481

906. [Done] Documentation cleanup and HTTP, WebSocket, package.luau and lent sections [15-11-2026] Nr 854 cef97c3

907. [Done] Cross-space require("space.NAME") in HTTP route handlers [16-11-2026] Nr 857 c024d75

908. [Done] Target-space resolution while function sync fills its scratch [16-11-2026] Nr 856 c024d75

909. [Done] Server-initiated WebSocket push, barch.ws.send and barch.ws.close [15-11-2026] Nr 855 f08fd67

910. [Done] Multi-key getBuffers; XXH64 tx hash; sparse free bins [17-11-2026] Nr 864 ae1ee09

911. [Done] Route handlers park on outbound I/O [16-11-2026] Nr 858 c024d75

912. [Done] Seeded hash for the in-memory indexes; routing stays fixed [17-11-2026] Nr 862 c024d75

913. [Done] Auth db is a single shard ART with no hash index [16-11-2026] Nr 859 c024d75

914. [Done] Docs example: route a Luau miss fill by key prefix [17-11-2026] Nr 860 c024d75

915. [Done] KEYS and VALUES list cached-miss tombs [17-11-2026] Nr 861 c024d75

916. [Done] TestTxThroughput layer shard check made deterministic [17-11-2026] Nr 863 b9f5956

917. Byte-range patch entries in the transaction overlay.
   split from 910. setBufferAt in a transaction copies the whole value into the overlay. At 128 KiB that copy is 22% of a row write. A patch entry (key, offset, bytes) would skip it. It touches the overlay's reads, COMMITTX's apply, the change log and AOF records, Raft replay and replication. Settled by a design the author agrees to before code: where patches live, how a read merges them, and what goes into the log.
   18-11-2026, before any patch leaf: the 22% was not the copy itself. `s.insert` from a char* into a heap::vector copies a byte at a time, since libstdc++ only uses memmove for std::allocator. It was 44% of a 128 KiB row. Fixed with `value_type::append_to` (one memcpy) in setBufferAt, APPEND/PREPEND and SETRANGE. Also: a transaction's first in-place write goes into the copy through_source kept, as a second write does, and through_source no longer copies a plain value into a std::string. 128 KiB rows in a transaction: 1,453 to 3,032 rows/s; 8 KiB: about 6,000 to 11,528. What's left is two full hashes, 59%: `tx_overlay_reads::writing` at the first write (28%) and `overlay_writes` at COMMITTX (29%). Stage 1's patch leaf would remove the second and the overlay copy (about 7%), not the first. Open: whether that is worth the read-path risk.

918. [Done] TestPopPark hold hook no longer locks the hold file on Windows [18-11-2026] Nr 865 8a0bf08

919. [Done] Parked client that sends more then disconnects is let go [18-11-2026] Nr 866 8a0bf08
920. [Done] Tractability ledger and park/watch core [18-11-2026] Nr 867 8a0bf08
921. [Done] A park's first read sees a hang-up that came first: EPOLL_CTL_MOD on arm [18-11-2026] Nr 868 8a0bf08
922. [Done] Windows lets a parked client go when it sends more and disconnects [19-11-2026] Nr 892 61fa2c7
923. [Done] Parked client with pipelined bytes no longer spins: the park keeps a read out [18-11-2026] Nr 869 8a0bf08
924. [Done] Parked client behind a full parser is let go; past rpc_query_buffer_limit it is closed [18-11-2026] Nr 870 8a0bf08
925. [Done] A stalled KEYS reader no longer holds its space's tx_gate [18-11-2026] Nr 871 8a0bf08
926. [Done] A pop sent as space:CMD answers from that space; a flush keeps parked clients [18-11-2026] Nr 872 8a0bf08

927. [Done] TRACTABILITY.md defines a hotspot [18-11-2026] Nr 873 8a0bf08

928. [Done] TRACTABILITY.md explains hotspots, state explosion, and where it lives [18-11-2026] Nr 874 8a0bf08

929. [Done] Split `src/foreign/luau_driver.cpp` into bounded-state modules [21-11-2026] Nr 906 8d38af5

930. [Done] Read chain modes in a core; held and lost replies [18-11-2026] Nr 875 8a0bf08

931. [Done] Async batches: USE, HELLO, MULTI held out of a batch [18-11-2026] Nr 876 8a0bf08

932. [Done] Session collector: TLS sessions shut and let go at read end [18-11-2026] Nr 877 61fa2c7

933. [Done] A half closed session stays where stop() can reach it [19-11-2026] Nr 890 61fa2c7

934. [Done] Windows peek after a FIN or reset [19-11-2026] Nr 891 61fa2c7

935. [Done] A batch stops when its reply can't be written [19-11-2026] Nr 888 61fa2c7

936. [Done] HGETALL answers a map under RESP3 [19-11-2026] Nr 889 61fa2c7

937. [Done] Raft write paths: INDEX reads on a follower [18-11-2026] Nr 878 61fa2c7

938. [Done] Transactions: the commit gate's rules in a core [18-11-2026] Nr 879 61fa2c7

939. [Done] Saves while writing: one writer per save view [18-11-2026] Nr 880 61fa2c7


940. [Done] Eviction: page pick with no pages, sweep rules core [18-11-2026] Nr 881 61fa2c7
941. [Done] Function sync and queues: lost wake, post after stop, wake core [18-11-2026] Nr 882 61fa2c7

942. [Done] Luau calls: a raise after park_call, park core [18-11-2026] Nr 883 61fa2c7
943. [Done] Streamed replies: a failed write let go, stream core [19-11-2026] Nr 884 61fa2c7
944. [Done] Block registration: a park across a space that goes away, block core [19-11-2026] Nr 885 61fa2c7
945. [Done] A connection that ran USE on a dropped space [19-11-2026] Nr 886 61fa2c7
946. [Done] The users seed word, and a client that names it [19-11-2026] Nr 887 61fa2c7
947. `TestTxWorkloadForUpdate` failed once: the cinema workload stalled about 60 s.
   Seen in the RelWithDebInfo short set for TODO 945, seed 70910110. Four transactions
   passed `tx_max_age_ms` (60000 ms), and one COMMITTX came after its abort. Three
   reruns with the same seed passed in 0.1 s. The workload never drops a space.
   Unverified: what held a transaction open for 60 s. A lock wait, a stalled io thread
   shared with a busy connection, or load from the parallel tests.
   Settled by: a forced interleaving that reproduces the stall, then a fix; or a log
   of the lock waits from a failing run.
   Found so far [19-11-2026]:
   - 140 more runs passed: cinema alone, 6 at a time, and the full workload, 8 at a
     time. Not reproduced.
   - The journal shows no machine freeze at the time of the failure.
   - The failing run had no lock timeouts and no client socket timeouts. Each reply
     came within 60 s. The next command of the same transaction found it past the age.
   - Unexplained: "COMMITTX without BEGINTX". BEGINTX sits outside the client's try,
     so its error would have shown. A transaction closed between the two, or replies
     out of step, would explain it.
   - Added: an age abort now logs once what the transaction did last. The space, the
     age, the command or "idle", any wait still on, and the last lock wait that ended
     with its holder and length. `tx_status::last_wait` keeps that wait;
     `tx_lock_waiting` fills it as the wait ends. TestTxWorkloadForUpdate prints those
     lines from the server log when it fails. Hand-checked: an idle transaction logs
     "last idle for 500 ms; no lock wait", a parked one names the lock, its holder and
     999 ms.
   Next: wait for the next failure and read its "aborted at" lines.

948. [Done] RESP3 pair shapes and HGETALL of a missing key [20-11-2026] Nr 895 61fa2c7

949. [Done] TestBpopThread's query limit case takes a failed send as the close [19-11-2026] Nr 893 61fa2c7

950. [Done] ZINCRBY by 0 deletes the member [20-11-2026] Nr 896 61fa2c7

951. [Done] ZSCAN is not a command [20-11-2026] Nr 897 61fa2c7

952. [Done] Names that look like numbers collide [20-11-2026] Nr 898 61fa2c7

953. [Done] A failed RETRIEVE send leaves a shard frozen [20-11-2026] Nr 899 913688f

954. [Done] Dictionary counts and Windows tests on CI [20-11-2026] Nr 900 913688f

955. [Done] Pessimistic commit checked container keys in the wrong shard [20-11-2026] Nr 901 913688f

956. [Done] TestSessionEnd counted a probe connection on Windows [21-11-2026] Nr 902 f916120

957. [Done] Test clients resent a command on a new connection, and lost USE [21-11-2026] Nr 904 004e31b

958. [Done] Luau barch.uuidAsBuffer() and UUID buffer helpers [21-11-2026] Nr 905 f16ec94

959. TestFunctionLimits fails on the coverage runner since 957. Two runs (f16ec94,
   8599b4e) fail "calls waiting for a worker aren't charged for it": 100 of 100 calls
   of ~20ms time out against a 300ms running deadline, and the crowd takes 7.3s.
   Asked on 21-11-2026 to fix it. Found so far:
   - The coverage build's counters are locked adds (`-fprofile-update=atomic`). In a
     local coverage tree one call took 0.05s alone and 0.36-0.43s with 2 or 4 at
     once. RelWithDebInfo stays at 0.022s. That is running time, so the server is
     right to charge it. The test calibrated ~20ms on one call alone, so in the
     crowd each call cost about 10x that, close to the 15x headroom.
   - Before 957 the crowd's 7s passed the client's 5s timeout. Threads died with
     TimeoutError and added nothing to the count, so the check passed with no
     results. A local coverage run with the old `scale.py` shows those threads die.
   - Fix: the test calibrates ~20ms with 4 calls at once. In coverage the crowd now
     takes 0.4-0.5s, 0 timed out, 5 of 5 on 2 CPUs. Passes in RWD, ASan and TSan.
   Not reproduced here: HEAD passes locally even on 2 CPUs. Settled when the
   coverage CI passes with the fix.

960. [Done] getBuffers copies once and locks a shard once a run [22-11-2026] Nr 907 85570a8
961. [Done] getBufferAt copies once [22-11-2026] Nr 908 85570a8

962. [Done] barch.store.cursor range reads, stage 2 left out [23-11-2026] Nr 910 85570a8

963. [Done] Transaction reads on configuration hide secrets [23-11-2026] Nr 911 85570a8

964. [Done] Balancer's upward shed inserts in key order [23-11-2026] Nr 912 7c4c96a

965. [Done] New leaves skip the allocator's zeroing [24-11-2026] Nr 913 dafed50

966. [Done] barch.vec bitmaps: compare, bits, foldBits, maskBits [24-11-2026] Nr 914 dafed50

967. [Done] barch.vec bitmaps take bit offsets; byte masks via compare [24-11-2026] Nr 915 dafed50

968. [Done] Per-space fs_chunk_size sets the default chunk [25-11-2026] Nr 916 594e20d

969. [Done] barch.vec kernels read a store cursor's value in place [25-11-2026] Nr 917 887548a

970. [Done] vec.fold with a none no longer runs scalar [26-11-2026] Nr 918 764934b

971. [Done] TestClusterTxWalk leader-change check waits on a hold file, not a pause [26-11-2026] Nr 919 05d5c09

972. [Done] AVX-512 block masks joined with kunpack, not widened and shifted [26-11-2026] Nr 920 0cbfc7c

973. [Done] Release v0.5.8b [27-11-2026] Nr 921 d915a6b

974. [Done] AWS Marketplace AMI for barchd [27-11-2026] Nr 922 782c9aa

975. [Done] Debezium push and arm64 for the AWS image [27-11-2026] Nr 923 782c9aa

976. [Done] Product sheet says BEGINTX, not STARTTX [27-11-2026] Nr 924 782c9aa

977. [Done] XADD for Debezium's Redis sink, as a Luau package synced from git [27-11-2026] Nr 925 782c9aa

978. [Done] barchex in the AWS image: S3 backup and vector search [27-11-2026] Nr 926 782c9aa

979. [Done] Use barchex STREAMS for XADD instead of the AMI's own [27-11-2026] Nr 927 782c9aa

980. [Done] An overdue key is gone before the sweep takes it [27-11-2026] Nr 928 782c9aa

981. [Done] Pin barchex main with STREAMS in the AWS image [27-11-2026] Nr 929 567e120

982. [Done] First real AMI build: Python for configure, Debezium config/ [27-11-2026] Nr 930 631c182

983. [Done] barch configures without Python or SWIG [27-11-2026] Nr 931 631c182

984. [Done] Replace boolean state bags with std::variant in resp_session, http_pending, and Luau run_ctx/call_job [28-11-2026] Nr 932 1b4ac87

985. [Done] Eliminate mixed atomic/non-atomic races in configuration.cpp and leaf::set_lru [28-11-2026] Nr 933 1b4ac87

986. [Done] Break shared_ptr reference cycles structurally in luau_scheduler.cpp and http_api.cpp [28-11-2026] Nr 934 1b4ac87

987. [Done] Replace lock_busy_unwind exceptions with lock_wait::pending [28-11-2026] Nr 935 1b4ac87

988. [Done] Rewrite deploy/aws/LISTING.md in plainer English [29-11-2026] Nr 936 1b4ac87

989. [Done] Clean up internal agent phrasing in deploy/aws/ [29-11-2026] Nr 937 1b4ac87

990. [Done] Streamline deploy/aws/LISTING.md for readability [29-11-2026] Nr 938 1b4ac87

991. [Done] Add v0.5.8b non-clustering features to deploy/aws/LISTING.md [29-11-2026] Nr 939 1b4ac87

988. [Done] Test launch of the amd64 AMI on two m7a.large [28-11-2026] Nr 936 1b4ac87

989. [Done] First boot no longer SIGKILLs its own barchd [28-11-2026] Nr 937 1b4ac87

990. [Done] arm64 AMI built, on an armv8-a baseline [28-11-2026] Nr 938 1b4ac87

991. [Done] Test launch of the arm64 AMI on two t4g.small [28-11-2026] Nr 939 1b4ac87

992. [Done] amd64 AMI rebuilt with the setpriv first boot [28-11-2026] Nr 940 1b4ac87

993. [Done] CDC tested against RDS Postgres; cdc needs +stats [28-11-2026] Nr 941 92d6b43
994. [Done] Both AMIs rebuilt with the CDC fixes [28-11-2026] Nr 942 92d6b43
995. [Done] Test launch of the DONE 942 AMIs [29-11-2026] Nr 943 92d6b43
996. [Done] Marketplace AMI ingestion role created [29-11-2026] Nr 944 92d6b43
997. [Done] Marketplace listing text drafted [29-11-2026] Nr 945 92d6b43
998. [Done] Listing rewritten around differentiators and restart [29-11-2026] Nr 946 92d6b43
999. [Done] Listing uses the 20M keys/s restart figure [29-11-2026] Nr 947 92d6b43
1000. [Done] Listing quotes the 10M-key restart run [29-11-2026] Nr 948 92d6b43
1001. [Done] Listing quotes the 373-shard throughput run [29-11-2026] Nr 949 92d6b43
1002. [Done] Listing leads with the ordered-keys throughput run [29-11-2026] Nr 950 92d6b43
1003. [Done] Listing quotes the ordered run in high power mode [29-11-2026] Nr 951 92d6b43
1004. [Done] The default space keeps a change log with node_aof [29-11-2026] Nr 952 9679778
1005. [Done] The queue consumer no longer stalls under a fast publisher [29-11-2026] Nr 953 9679778
1006. [Done] AWS CDC stress rerun with DONE 952 and DONE 953 [29-11-2026] Nr 954 9679778

1007. [Done] A queue_file add makes two synchronous writes, not three [29-11-2026] Nr 955 9679778

1008. [Done] CDC checkpoints on the Postgres WAL, with no sync per message [30-11-2026] Nr 956 17338be

1009. [Done] The cdc user can use the Redis offset store [30-11-2026] Nr 957 a67e721

1010. [Done] CDC throughput with the checkpoint build, uncapped [30-11-2026] Nr 958 a67e721

1011. [Done] Deliver CDC queue messages in batches [01-12-2026] Nr 959 a67e721

1012. [Done] CDC throughput on AWS with batch = 500 [01-12-2026] Nr 960 a67e721

1013. [Done] Use find_for_insert + insert_claimed in shard::insert_unlogged for hybrid fills [01-12-2026] Nr 961 a67e721

1014. [Done] Optimize ART insert: non-RMW per-shard counters, single-pass iterative insert, and cached node growth [01-12-2026] Nr 962 8daeee8

1015. [Done] Shrink alloc_pair::lru_l1 to an 8-byte lazy pointer [01-12-2026] Nr 963 2c7064f

1015. [Done] Queue waits before retrying a failed head; refused handler user is blocked [01-12-2026] Nr 963 e37e76b

1016. [Done] TestClusterSplit waits for 50 writes instead of timing one second [01-12-2026] Nr 964 e37e76b

1017. [Done] json.hpp fetch has a fallback URL [01-12-2026] Nr 965 4a5f3f5

1018. [Done] barch.store.mutex, a lock per name; barchex streams lock per stream [01-12-2026] Nr 966 4a5f3f5

1019. [Done] barch.store.mutex spins before it sleeps [02-12-2026] Nr 967 4a5f3f5

1020. [Done] NuRaft shutdown takes its lock around srv_to_join_ [02-12-2026] Nr 968 1d0bebf

1021. [Done] The memory limit counts the function states; INFO shows closeness [02-12-2026] Nr 969 1d0bebf

1022. [Done] TestLuauMemLimit skips the malloc check on Windows [03-12-2026] Nr 970 e173186

1023. [Done] barchd takes a Unix socket path on its command line [04-12-2026] Nr 971 65fd740

1024. [Done] An io_uring RESP stack beside asio [04-12-2026] Nr 972 65fd740

1025. [Done] io_uring is the default RESP stack [04-12-2026] Nr 973 65fd740

1026. [Done] Optimize 1:10 W:R GET hot path from perf profile [04-12-2026] Nr 974 65fd740

1027. [Done] TestTxList's listed_now let a handshake timeout through [04-12-2026] Nr 975 c21114b

1028. [Done] io_uring socket buffers, receive buffer size, RECV_ZC: tried, reverted [04-12-2026] Nr 976 930eb0e

1029. [Done] ART prefetch for pipelined SETs: built, slower, reverted [04-12-2026] Nr 977 930eb0e

1030. [Done] Reader spin before a writer sleeps: no gain on HEAD, reverted [04-12-2026] Nr 978 930eb0e

1031. [Done] barchd ships in the Linux releases with RUNBARCHD.md [05-12-2026] Nr 979 49a7484

1032. [Done] BARCH_MARCH for the Linux build, x86-64-v3 in the releases [05-12-2026] Nr 980 49a7484

1033. [Done] NumKong at x86-64-v3 against native, measured [05-12-2026] Nr 981 49a7484

1034. [Done] NumKong's AVX-512 kernels back in the x86-64-v3 build [05-12-2026] Nr 982 49a7484

1035. [Done] NumKong's ISA probes in the win32 build [05-12-2026] Nr 983 49a7484

1036. [Done] win32 README on the AVX-512 kernels [05-12-2026] Nr 984 49a7484

1037. [Done] RUNBARCHD.md on the AVX-512 kernels [05-12-2026] Nr 985 716f6b1

1038. [Done] README.md on the AVX-512 kernels [05-12-2026] Nr 986 716f6b1

1039. [Done] Docs site on CPUs and the AVX-512 kernels [05-12-2026] Nr 987 716f6b1
1040. [Done] Docs site platform warning covers Windows [05-12-2026] Nr 988 716f6b1
1041. [Done] Docs site lists the release downloads, Windows included [05-12-2026] Nr 989 716f6b1
1042. [Done] RUNBARCHD.md points to the Windows download [05-12-2026] Nr 990 716f6b1
1043. [Done] README.md intro points to the release downloads [05-12-2026] Nr 991 716f6b1
1044. [Done] win32/README.md lists the Windows downloads [05-12-2026] Nr 992 716f6b1
1045. [Done] REST task example uses require, not CALLF [05-12-2026] Nr 993 4eb5473
1046. [Done] A package's HTTP server starts after its after hook [05-12-2026] Nr 994 4eb5473
1047. Windows CI failed TestPackage on 9cab3e1 (TODO 1046's test). The after
   hook's http.request to the not-yet-open HTTP port isn't refused at once on
   Windows. The hook ran into its deadline ("FUNCTION timeout"), and the
   failed first sync made barchd exit. Settled by a probe with no network:
   the hook asks `HTTP STATUS`, which says "stopped" until HTTP starts. It
   must still fail on the old order, and pass on Linux and under wine.
1048. [Done] TestRangeDepends pins its second source instead of waiting [05-12-2026] Nr 995 5ca6536
1049. [Done] Docs site states the HTTP ssl option's rules [06-12-2026] Nr 996 4174695
1050. [Done] HTTP STATUS says ssl=TLS for a cert with no proto [06-12-2026] Nr 998 4174695

1051. [Done] Add "What BARCH is" and "How it can be used" summary to README.md [06-12-2026] Nr 997 4174695
1052. [Done] CI fixes: Windows TestHttps path quoting, TSan TestPopPark close race [06-12-2026] Nr 999 0b4fa5d
1053. [Done] Two races on HTTP STOP under TSan: Crow shutdown flag, start handshake [07-12-2026] Nr 1000 e73f1b9
1054. Standing check: forks of NuRaft and Crow. Both carry patches that the
   configure applies by string replace: NuRaft four (TODO 615, 623, 675,
   1020), Crow three in cmake/ plus the win32 ones. Plan: the user makes
   forks with a `barch` branch cut from the pinned tags (NuRaft v3.0.0,
   Crow v1.2.1.2). Each patch becomes one commit that names its TODO. The
   Windows-only Crow change goes behind `#ifdef _WIN32`. CMakeLists.txt and
   win32/CMakeLists.txt then pin the forks by commit hash and drop the
   string-replace code. Race fixes also go upstream as PRs. Unknown: whether
   one Crow tree can then serve both builds (see the separate win32 Crow).
   Settled for this round when the build uses the forks, the TSan, release
   and wine runs pass, and each fork commit notes its upstream state. Each
   later round checks upstream for new releases, rebases the branches, and
   drops commits upstream has taken. That round gets a new entry when this
   one closes.
   Progress 07-12-2026: forks exist at tjizep/NuRaft and tjizep/Crow. Their
   tags point at the same commits as upstream, and the fork's NuRaft
   tarball has the same SHA256. Both build files now fetch from the forks
   at the old tags, and the string-replace patches still run.
   Progress 07-12-2026, later: `barch` branches pushed. NuRaft 651c3e8 has
   four commits on v3.0.0 (615, 623, 675, 1020). Crow 9da2cf56 has three
   on v1.2.1.2 (234, 911, and 599 behind `#ifdef _WIN32` through
   CROW_ACCEPTOR_REUSE_ADDR). Both build files pin those commits. NuRaft
   has a new SHA256, and Crow dropped GIT_SHALLOW because a shallow clone
   can't fetch by hash. The NuRaft patch code and the 234, 911 and 599
   Crow patch code are gone, along with cmake/crow_tcp_nodelay.cmake and
   cmake/crow_deferred_end.cmake. The TODO 1053 patch still runs on top.
   It moves into the fork once 1053 settles. Checked: the four NuRaft
   files and crow.h compile against the branches, and a scratch configure
   fetched both pins and found every fix. Left: a full configure, the
   TSan, release and wine runs, and the upstream PRs.
   Progress 08-12-2026: a fresh tree like CI's cluster TSan job (TEST_OD,
   ADD_WASM, BARCH_CLUSTER, SANITIZE=thread, RelWithDebInfo) configured on
   the pins and built clean. `ctest -L cluster`: 77 of 77 passed. The short
   set at CI's settings (BARCH_COMPRESSION=zstd, scale 0.05): 235 of 236
   passed. No ThreadSanitizer report in either run. The one failure is
   TestClusterWrites. Its TRAIN and DICTIONARY/SET checks get a different
   dictionary from each member. It fails every time with
   BARCH_COMPRESSION=zstd and passes without it, and it passed in the
   cluster set. The NuRaft commits only add locks, so the pins are not the
   likely cause. CI never runs that pair: the short TSan job has no
   cluster. Left: the release and wine runs, and the upstream PRs.
   Progress 08-12-2026, later: TODO 1055 fixed TestClusterWrites (DONE
   1001). Release tree on the pins (TEST_OD, ADD_WASM, BARCH_CLUSTER),
   full ctest with BARCH_COMPRESSION=zstd: 416 of 417. The one failure is
   TestFunctionEviction, which fails the same way on the 07-12 build from
   before the pins (TODO 1056), so it is not the forks. Windows
   cross-build (Release, ADD_WASM, python module) fetched Crow 9da2cf56
   and built clean. smoke_test.py passes under wine. run_tests.py under
   wine: 255 passed, 89 skipped, 9 failed. Eight fail on "git" not found:
   the local wine has no MinGit (TestBarchd, TestPackage, TestSyncRace,
   TestPackageDepends, TestPackageLibrary, TestPackageLibraryStress,
   TestFunctionSync, TestGitRepos). TestParkRaise sets BARCH_TEST_FAULT
   from inside Python, which the msvcrt module from Ubuntu's MinGW does
   not see (win32/README.md). Set before wine starts, it passes. The
   Windows build has no NuRaft, so wine covers Crow only. Left: the
   upstream PRs.
1055. [Done] Raft space zstd dictionary: leader trains, logs it as one entry [08-12-2026] Nr 1001 e73f1b9
1056. [Done] Eviction sweep stopped short on the batched memory count [09-12-2026] Nr 1002 e1e816c
1057. [Done] Antithesis integration phases 1 and 2 [09-12-2026] Nr 1003 e1e816c
1058. [Done] Port barch to clang [09-12-2026] Nr 1004 e1e816c
1059. [Done] Antithesis phase 3: assertions [09-12-2026] Nr 1005 e1e816c
1060. [Done] Antithesis phase 4: the schedule [09-12-2026] Nr 1006 e1e816c
1061. [Done] Antithesis membership driver read the node id wrong [09-12-2026] Nr 1007 e1e816c
1062. [Done] Cluster soak, stage 1: faults in the local harness [09-12-2026] Nr 1008 e1e816c
1063. [Done] A group rebuild stalls when its source dies [10-12-2026] Nr 1009 e1e816c
1064. [Done] A rebuilt member's digest named the others' applied index with another checksum [10-12-2026] Nr 1010 e1e816c
1065. [Done] Cluster soak, stage 2: a linearizability check [10-12-2026] Nr 1011 e1e816c

1066. [Done] A write whose commit is unknown stays readable on the old leader [10-12-2026] Nr 1012 e1e816c

1067. [Done] The soak can't tell if a held read was refused [10-12-2026] Nr 1013 e1e816c

1068. [Done] Rename antithesis/ to soak_testing/ [10-12-2026] Nr 1014 e1e816c

1069. [Done] Run Elle on the soak histories; the EDN merged rounds' keys [10-12-2026] Nr 1015 e1e816c

1070. [Done] Run Elle in the soak workflow [10-12-2026] Nr 1016 e1e816c

1071. [Done] Soak rounds run until the nemesis has done a set number of faults [10-12-2026] Nr 1017 2bec872

1072. [Done] Write a phased test plan in TEST-PLAN.md [10-12-2026] Nr 1018 d9ae201

1073. [Done] Phase 1 of TEST-PLAN.md: add UBSan to CMakeLists.txt, fix findings, wire CI [10-12-2026] Nr 1019 d9ae201

1074. [Done] Add rpc_timeout_s to test/configtest.py to fix CI [10-12-2026] Nr 1020 d9ae201

1075. [Done] Phase 2 of TEST-PLAN.md: add fuzz harness, five targets, and fix redis_parser OOB read [10-12-2026] Nr 1021 d9ae201

1076. [Done] Phase 3 of TEST-PLAN.md: stateful differential fuzzers for tx_locks and ART [10-12-2026] Nr 1022 5424dfb

1077. [Done] Phase 4 of TEST-PLAN.md: harder nemesis faults and multi-key tx Elle checker [10-12-2026] Nr 1023 5424dfb

1078. [Done] Phase 5 of TEST-PLAN.md: torn-write fuzzer, Valkey diff fuzzer, and HEXISTS fix [10-12-2026] Nr 1024 5424dfb

1079. [Done] Fix 12-byte remote OOM DoS in redis_parser caught by CI libFuzzer [11-12-2026] Nr 1025 c3eca1d

1080. [Done] Wire new fuzz, crash, differential, and tx Elle tests into push CI [11-12-2026] Nr 1026 c3eca1d

1081. [Done] Fetch elle-cli in ubuntu24-asan.yml so TestTxElle runs Elle on every push [11-12-2026] Nr 1027 c3eca1d

1082. [Done] Link OpenSSL into fuzz_art_oracle for Clang CI build [11-12-2026] Nr 1028 db7912e

1083. [Done] Fix stack-buffer-overflow in queue_file::ring_read caught by CI libFuzzer [11-12-2026] Nr 1029 9878d82

1084. [Done] Fix abort in art::erase (recursive_delete) on short key under long prefix [11-12-2026] Nr 1030 2560f21

1085. [Done] Expand ${CMAKE_SOURCE_DIR} in win32/run_tests.py to fix Windows CI [11-12-2026] Nr 1031 fdae092

1086. [Done] Add acquire fence after t.use_count() == 1 in tx_versions::recycle [11-12-2026] Nr 1032 fdae092

1087. [Done] Refactor ZOPER in src/ordered_api.cpp to spill large sets to scratch::map [11-12-2026] Nr 1033 1432c9f

1088. [Done] Use heap::map for ZOPER's small-path accumulator [12-12-2026] Nr 1034 1432c9f

1089. [Done] Add 1 MiB byte threshold to ZOPER scratch::map spill [12-12-2026] Nr 1035 1432c9f

1090. [Done] Write a memory stability plan for normal requests [12-12-2026] Nr 1036 af04d7a

1091. [Done] Measure memory between samples and during commands [12-12-2026] Nr 1037 af04d7a

1092. [Done] Establish the memory baseline for normal use [12-12-2026] Nr 1038 af04d7a

1093. [Done] Report per-request and shared working memory [12-12-2026] Nr 1039 b39b389

1094. [Done] Reduce the working set in phase 4 [12-12-2026] Nr 1040 b39b389

1095. [Done] HSCAN, ZSCAN and SCAN inside MULTI split in the EXEC reply [13-12-2026] Nr 1041 b39b389

1096. [Done] Soak reads driver failed on TRYAGAIN [13-12-2026] Nr 1042 b39b389

1097. [Done] Cheaper working-memory accounting on the hot path [13-12-2026] Nr 1043 279f148

1098. [Done] zstd compressed sorted-set, hash and list entries [13-12-2026] Nr 1044 d88eb80

1099. [Done] TestClusterUsers hang, AUTH vs get_auth lock cycle [13-12-2026] Nr 1045 d88eb80

1100. [Done] Windows smoke test SAVE timeout, slow runner [13-12-2026] Nr 1047 d88eb80

1101. [Done] Crow default request left bools unset, UBSan in TestWebsocket [13-12-2026] Nr 1046 d88eb80

1102. [Done] Dec 2 build no faster than now; slowdowns are the machine [13-12-2026] Nr 1048 84333de

1103. [Done] Reply framing when a reply fails part way [14-12-2026] Nr 1049 84333de

1104. [Done] Reserve before a write changes anything [14-12-2026] Nr 1050 84333de

1105. [Done] Reserve in the remaining write commands [15-12-2026] Nr 1051 84333de

1106. [Done] Phase 5 results recorded in MEMORY-STABILITY-PLAN.md [16-12-2026] Nr 1052 84333de

1107. [Done] Phase 6 started: memory label, rounds with a save, spread [16-12-2026] Nr 1053 84333de

1108. [Done] First SAVE no longer maps unwritten arena pages [16-12-2026] Nr 1054 84333de

1109. [Done] Early growth in mixed is per-connection reply buffers [16-12-2026] Nr 1055 84333de

1110. [Done] Reply buffers over 64 KiB freed when cleared [16-12-2026] Nr 1056 84333de

1111. [Done] Cost of the 64 KiB reply cap on large replies [16-12-2026] Nr 1057 84333de

1112. [Done] Cheaper large reply buffers: no zero fill, one step to the last size [16-12-2026] Nr 1058 84333de

1113. [Done] Compare a memory_baseline.py run against saved limits [16-12-2026] Nr 1059 84333de

1114. [Done] Each command in EXEC or a pipelined batch counts its own work [16-12-2026] Nr 1060 84333de

1115. [Done] A reply with no room for its error closes the connection [16-12-2026] Nr 1061 84333de

1116. [Done] Storage growth is not charged to the request [16-12-2026] Nr 1062 84333de

1117. [Done] A write that runs out of heap fails whole; previous() fixed on node48/node256 [16-12-2026] Nr 1063 84333de

1118. [Done] A woken pop out of memory, and pops that write before they reply [17-12-2026] Nr 1064 84333de

1119. [Done] LMOVE writes after it replies, list_take name NUL [17-12-2026] Nr 1065 84333de

1120. [Done] hash_insert makes the new leaf before it frees the old one [17-12-2026] Nr 1066 84333de

1121. [Done] Switching ordered on a space that holds keys is refused [17-12-2026] Nr 1067 84333de

1122. [Done] CI failures after the 1121 refusal [17-12-2026] Nr 1068 55e98ad

1123. [Done] MGET and tombstones: no gap, comment corrected [17-12-2026] Nr 1069 55e98ad

1124. [Done] MOVE, COPY DB and INCR on compressed or hashed leaves: confirmed [17-12-2026] Nr 1070 55e98ad

1125. [Done] MOVE, COPY DB and INCR handle compressed and hashed leaves [17-12-2026] Nr 1071 55e98ad

1126. [Done] Live-read accessor step one: plain_value and read_live [17-12-2026] Nr 1072 55e98ad

1127. [Done] Key walks hide what a read hides [18-12-2026] Nr 1073 55e98ad


1128. [Done] DEPENDS overdue keys hide the base key in walks [18-12-2026] Nr 1074 55e98ad

1129. [Done] Raw shard accessors named raw_ [18-12-2026] Nr 1075 55e98ad

1130. [Done] The shard decides hash or tree, not the caller [18-12-2026] Nr 1076 55e98ad

1131. [Done] INCRBYFLOAT and HINCRBYFLOAT refuse a sum that is not finite [19-12-2026] Nr 1077 55e98ad

1132. [Done] One helper copies a leaf to another key or space; copies take the source TTL [19-12-2026] Nr 1078 55e98ad

1133. [Done] DBSIZE in an unordered space counts the hash and the tree [19-12-2026] Nr 1079 55e98ad

1134. [Done] A load moves an old save's container keys from the hash to the tree [19-12-2026] Nr 1080 55e98ad

1135. [Done] Test a load where the tree and the hash hold the same container key [19-12-2026] Nr 1081 55e98ad

1136. [Done] A skipped test reports as skipped: exit 77 and SKIP_RETURN_CODE [19-12-2026] Nr 1082 55e98ad

1137. [Done] Mutation testing plan and a 5-mutant proof run [19-12-2026] Nr 1083 dd6b985

1138. [Done] Both proof-run survivors survive the full suite [19-12-2026] Nr 1084 dd6b985

1139. [Done] A SET over a hashed tomb takes it off the count; test for tombs across a load [19-12-2026] Nr 1085 dd6b985

1140. [Done] A test that COUNT skips overdue keys after a restart [19-12-2026] Nr 1086 dd6b985

1141. [Done] One place changes a leaf's tomb state and the tomb count [19-12-2026] Nr 1087 dd6b985

1142. [Done] DBSIZE and EXISTS in an unordered DEPENDS space [19-12-2026] Nr 1088 dd6b985

1143. [Done] NuRaft timer handler ran on a freed asio_rpc_client [19-12-2026] Nr 1090 4472569

1144. [Done] TestReplyKeep under TSan was measuring zstd [19-12-2026] Nr 1089 4472569

1145. [Done] A member of a split group joined the new group as an outsider [20-12-2026] Nr 1091 638f796

1146. [Done] docs/ADDITIONAL-TESTS.md: ways to find more bugs [20-12-2026] Nr 1092 638f796

1147. Named test hold points, so a test can force a race at any of them (20-12-2026)
    Asked: "then we can start with 1 and 2", item 1. Generalize
    BARCH_TEST_HANDOFF_HOLD (TODO 1145) into named points that a test switches on.
    Open: which points, what each waits for, and whether a sweep runs the cluster
    tests once per point. Settled by: the design agreed, the hold points in, and
    each one shown to force a real interleaving in a test.
    So far (20-12-2026): src/test_point.h, BARCH_TEST_POINTS and
    BARCH_TEST_POINT_DIR, hold and crash armed by files, docs/TEST-POINTS.md,
    ticks in CLUSTER INFO. handoff_applied replaces BARCH_TEST_HANDOFF_HOLD. Its
    hold case fails 2 of 2 on the old order and passes 4 of 4 on the fix; its
    crash case found TODO 1149. Left: more points, the old one-off hooks moved
    onto points, and a sweep.

1148. [Done] Clang thread-safety annotations on every mutex in src/ that guards named state [21-12-2026] Nr 1096 ef71221

1149. [Done] A follower killed after a split's hand-off rejoined as an outsider [20-12-2026] Nr 1093 23e1efa

1150. [Done] TSan saw tx_versions::recycle race a Raft commit [21-12-2026] Nr 1094 23e1efa

1151. [Done] TestMgetCompressed failed under TSan: the cold-key pass beat COMPRESS [21-12-2026] Nr 1095 9735ebd

1152. [Done] Crash points in the cluster, and the five bugs they found [22-12-2026] Nr 1097 ef71221

1153. [Done] Fuzz targets for Raft and function input, and the eight bugs they found [22-12-2026] Nr 1098 ef71221

1154. [Done] The NuRaft pin has TODO 1153's fixes, and CI passes on it [22-12-2026] Nr 1099 5973a9a

1155. [Done] TestQueueRetry read the queue's counts too early [22-12-2026] Nr 1100 5973a9a

1156. [Done] A Raft port held up to 1GB for a stranger [23-12-2026] Nr 1101 e413685

1157. [Done] KEYS over DEPENDS looked in the top space without its lock [23-12-2026] Nr 1102 e413685

1158. [Done] A removed node went on leading its groups [23-12-2026] Nr 1103 e413685

1159. [Done] `rebuild()` cleared `needs_rebuild` on a failed copy and skipped `SAVE` [26-12-2026] Nr 1104 ed23a90

1160. [Done] Snapshot installed across a split never updated `[from, to)` [26-12-2026] Nr 1105 ed23a90

1161. [Done] Forwarded cross-group batches bypassed `fence_from` [26-12-2026] Nr 1106 ed23a90

1162. [Done] `hand_off()` reset `fence_from` to `SIZE_MAX` on failure [26-12-2026] Nr 1107 ed23a90

1163. [Done] `pending_tx_from()` and `commit_tx()` did not strip `tx_range_bit` [26-12-2026] Nr 1108 ed23a90

1164. [Done] `CLUSTER DIGEST` only checked the first group of a split space [26-12-2026] Nr 1109 ed23a90

1165. [Done] `raft_group::promote()` skipped the `call` shutdown barrier [26-12-2026] Nr 1110 ed23a90

1166. [Done] `raft_callback_` raw `this` capture and `lease_valid()` config cache [26-12-2026] Nr 1111 ed23a90

1167. [Done] `group_store::install_next()` stale state and `write_at()` gap handling [26-12-2026] Nr 1112 ed23a90

1168. [Done] `raft_auth.cpp` HMACs did not bind the Raft group number [26-12-2026] Nr 1113 ed23a90

1169. Soak and Antithesis drivers for `CLUSTER SPLIT` and cross-group transactions (26-12-2026)
    Found in `soak_testing/README.md`. No soak or Antithesis driver runs `CLUSTER SPLIT` or cross-group transactions under faults, leaving the split fence, hand-off recovery, and multi-group transaction recovery untested under nemesis faults and Elle checks.
    So far (26-12-2026): added `tx` space (`16` seeded accounts in `soak_testing/setup.py`), `parallel_driver_tx` (concurrent `BEGINTX`/`COMMITTX` transfers and `KEYS` range walks), `singleton_driver_split` (`CLUSTER SPLIT` up to 4 groups), multi-group convergence and balance conservation checks in `eventually_converge`, wired into `run-template.sh` and `soak_testing/README.md`, syntax-checked with `py_compile`.
    Left: run `soak_testing/soak.sh` against Docker containers to verify under nemesis faults.
    Settled when `soak_testing/` drivers pass a fault-injected `soak.sh` run with convergence and invariant checks green.

1170. [Done] `leaf::set_shorter_value()` and `run_compress_cold_keys()` corrupted `expiry_ms` [26-12-2026] Nr 1114 eb075d1

1171. [Done] Hybrid direct replacement in `insert_unlogged()` skipped `erase_tomb(dl)` [26-12-2026] Nr 1115 eb075d1

1172. [Done] `hash_insert()` dropped `KEEPTTL`, and `is_leaf_direct_replacement()` mischecked it [26-12-2026] Nr 1116 eb075d1

1173. [Done] `erase_tomb(dl)` mutated live leaves before fallible allocation or callbacks [26-12-2026] Nr 1117 eb075d1

1174. [Done] `update_unlogged()` hash path erased before re-inserting [26-12-2026] Nr 1118 eb075d1

1175. [Done] `FOREIGN` batch read and Luau `cursor_value_read` read compressed leaves raw [26-12-2026] Nr 1119 eb075d1

1176. [Done] `COMPRESS` and `DECOMPRESS` skipped plain keys in unordered spaces [26-12-2026] Nr 1120 eb075d1

1177. [Done] `defrag_page()` dropped tomb TTLs and miscounted stats on hashed keys [26-12-2026] Nr 1121 eb075d1

1178. [Done] `insert_cached_miss()` with `ttl_ms == 0` kept an old expiry on an existing tomb [26-12-2026] Nr 1122 eb075d1


1179. [Done] `sharded_store::search_leaf()` skipped `route_moved()` and checked bloom unlocked [26-12-2026] Nr 1123 eb075d1

1180. [Done] `shard::tree_insert()` skipped `add_bloom(key)` on range moves [26-12-2026] Nr 1124 eb075d1

1181. [Done] Rebalance moves deleted from `from` before inserting into `to` [26-12-2026] Nr 1125 eb075d1

1182. [Done] Cached-miss tombs stalled `sweep()` and broke `repartition()` [26-12-2026] Nr 1126 eb075d1

1183. [Done] Foreign range-sharded spaces hung waiters and leaked flights across rebalances [26-12-2026] Nr 1127 eb075d1

1184. [Done] `RETRIEVE` loaded and installed the dictionary before `refit_routes()` [26-12-2026] Nr 1128 eb075d1

1185. [Done] Cluster `logical_copy()` misrouted range-sharded exports and skipped `refit_routes()` [26-12-2026] Nr 1129 eb075d1

1186. [Done] `set_space_ordered(spc, false)` allowed turning `ORDERED` off on range-sharded spaces [26-12-2026] Nr 1130 eb075d1

1187. [Done] `KSPACE MERGE` default path skipped locks and two-arg path raced `depends()` [26-12-2026] Nr 1131 eb075d1

1188. [Done] `clear_space()` kept stale `rindex` boundaries and `refit_routes()` ignored failure [26-12-2026] Nr 1132 eb075d1

1189. [Done] `TestRangeShardAudit` ran `CLUSTER INIT` on non-cluster builds, overflowed its port block, and raced compression [26-12-2026] Nr 1133 dc2a1eb

1190. [Done] `TestLeafState` failed OOM checks under `use_after_free_check=on` and raced background compression [26-12-2026] Nr 1134 dc2a1eb

1191. [Done] Cross-shard `maybe_erase()` race in `foreign.cpp` `finish_fetch()` [26-12-2026] Nr 1135 dc2a1eb

1192. [Done] `logical_allocator::free()` and `shrink()` threw `std::bad_alloc` from `erased.insert()` after mutating `allocated` [26-12-2026] Nr 1136 dc2a1eb

1193. [Done] `TestRangeShedOrder` regressed downward steps when `move_keys()` removed ascending [26-12-2026] Nr 1137 86471c6

1194. [Done] Centralize same-space leaf copying and moves in `art::leaf::to_vector()` and `barch::leaf_state` [26-12-2026] Nr 1138 86471c6

1195. [Done] Partial `fit()` moves and `shard::tree_insert()` hybrid OOM left keys unreachable in `TestRangeShardAudit` [26-12-2026] Nr 1139 30a45d8

1196. [Done] `art::iterative_insert()` leaked unlinked leaves on OOM in `alloc_node_ptr()` or `add_child()` [26-12-2026] Nr 1140 30a45d8

1197. [Done] `group_rt::load_xstate()` widened a split group's shard run from an older local snapshot on restart [26-12-2026] Nr 1141 142979a

1198. [Done] Centralize remaining leaf-state queries, decoded reads, expiry/compress transitions, and record/hash encoding in `barch::leaf_state` and rename `leaf::get_value()` to `raw_value()` [27-12-2026] Nr 1142 334cbe8

1199. [Done] Remove the per-shard static bloom filter (`static_bloom_filter`) [27-12-2026] Nr 1143 ac4fbf0

1200. [Done] Plain Raft writes bypassed pending transaction intents, read_intents, and range_intents [27-12-2026] Nr 1144 73ffb7a

1201. [Done] `COMMITTX` tore down locks, status, and `tx_live` before checking arity or handling early throws [27-12-2026] Nr 1145 73ffb7a

1202. [Done] `overlay_writes()` skipped expired overlay leaves and `tx_overlay_reads::each()` mis-hashed expired read-through leaves [27-12-2026] Nr 1146 73ffb7a

1203. [Done] `prior_record()` routed by key instead of shard and read through `DEPENDS` sources [27-12-2026] Nr 1147 73ffb7a

1204. [Done] `overlay_writes()` hardcoded `routing_hash` on range-sharded spaces [27-12-2026] Nr 1148 73ffb7a

1205. [Done] Parked pessimistic lock wakes dropped on shared reads/errors/timeouts, unload leaked `waits`, and span cycles checked only the first key [27-12-2026] Nr 1149 73ffb7a

1206. [Done] `lock_stored()` leaked a key lock permanently on `std::bad_alloc` in `t.locked.insert()` [27-12-2026] Nr 1150 73ffb7a

1207. [Done] `exec_as_transaction()` leaked an open transaction if `run_queued()` threw [27-12-2026] Nr 1151 73ffb7a

1208. [Done] Raft spaces took `tx_gate` shared for `INFO`, `PING`, `CLIENT`, and read-only `CALLF` [27-12-2026] Nr 1152 73ffb7a

1209. [Done] Non-string plain write commands skipped `tx_plain_wait()` and immediately threw `TXLOCKED` [27-12-2026] Nr 1153 73ffb7a

1210. [Done] Transaction/MVCC lifecycle cleanups (unordered scratch pool, monotonic Raft `txs` pruning, Raft clear re-check, `by_run` reset) [27-12-2026] Nr 1154 73ffb7a

1211. [Done] `aof::log::append_tx_commit()` left `shard_count = 0` in `last_by_count`, blocking `checkpoint_saved()` permanently [27-12-2026] Nr 1155 73ffb7a

1212. [Done] `shard::write_frozen()` leaked `saving` and `saving_view` on exception and skipped `data_dir_held()` [27-12-2026] Nr 1156 73ffb7a

1213. [Done] `aof::log::checkpoint_locked()` advanced `covered` before sync and `trim_to_last_checkpoint()` dropped `ident` without usability/held checks [27-12-2026] Nr 1157 73ffb7a

1214. [Done] `RETRIEVE` and `stream_load_space()` omitted `fail_space_on_failed_load()` on partial failure and duplicated post-load finalization [27-12-2026] Nr 1158 73ffb7a

1215. [Done] `EXPORT` skipped plain keys on unordered spaces and `IMPORT` silently loaded truncated bulk strings [27-12-2026] Nr 1159 73ffb7a

1216. [Done] `staged::commit()` opened an unlocked 1-shard transaction and leaked `transacted` on throw [27-12-2026] Nr 1160 73ffb7a

1217. [Done] `repl_api.cpp` had unguarded `stoi`/`stoull` parsing and held `repl_seen_lock` across `REPLRAFT` RPCs [27-12-2026] Nr 1161 73ffb7a

1218. [Done] `shard::_save()` skipped `log_saved_through` and `write_pair()` leaked `.wal` on `leaves_wal()` failure [27-12-2026] Nr 1162 73ffb7a

1219. [Done] Consolidate duplicate shard persistence metadata framing into `write_shard_meta()` and `read_shard_meta()` [27-12-2026] Nr 1163 73ffb7a

1220. [Done] Remove container write commands from `plain_write_args()` so `TestTxContainerRead` does not wait on string locks [28-12-2026] Nr 1164 87d0a70

1221. [Done] `shard::~shard()`, `free_list::~free_list()`, and `logical_allocator::rollback()` leaked global memory and free-list counters on `KSPACE DROP`, scratch destruction, and rollback [28-12-2026] Nr 1165 0895352

1222. [Done] File-backed arenas (`arena_map` / `arena_dir`) risked `SIGBUS` on runtime `arena_map=off` grow or failed reload and overflow on failed `commit()` grow [28-12-2026] Nr 1166 0895352

1223. [Done] `shard::run_defrag()` could throw OOM and wipe unordered pages under memory pressure and amplified CoW during frozen saves [28-12-2026] Nr 1167 0895352

1224. [Done] `free_bin::erase()` left empty `free_page` entries at `pages.back()`, stalling freelist reuse in `free_bin::pop()` [28-12-2026] Nr 1168 0895352

1225. [Done] `base_hash_arena::pop_last()` erased `last_page - 1` instead of `last_page` and `max_accessible_page()` underflowed on empty arenas [28-12-2026] Nr 1169 0895352

1226. [Done] `base_hash_arena` move/copy/borrow invariants, CoW bounds checks, and arena size rounding fixes [28-12-2026] Nr 1170 0895352

1227. [Done] `logical_allocator::clear()` wiped `backing_space` and `new_address()` freelist reuse leaked `fragmentation` and stale `fragmented` entries [28-12-2026] Nr 1171 0895352

1228. [Done] Hardened `.dat` and `.meta` load validation in `arena_retrieve()` and `load_snapshot()` against `abort()` and unbounded `reserve()` [28-12-2026] Nr 1172 0895352

1229. [Done] Unified staged allocator state loading (`read_emancipated_into` / `read_state_into`) and fixed `heap::buffer` self-move and `read()` byte count [28-12-2026] Nr 1173 0895352

1230. [Done] `base_key_spec::has_enum()` / `has()` / `match()` / `parse_set()` OOB read and NUL-termination bugs in `src/keyspec.h` [28-12-2026] Nr 1174 0895352

1231. [Done] Switch `base_key_spec::has_enum()` / `has_one()` / `has()` / `match()` to `std::string_view` with empty/non-empty split and ASCII first-byte pre-filter [28-12-2026] Nr 1175 0895352

1232. [Done] Fix `TestEmptySave` (`cleared_unsaved` flag on `shard`) and `TestSaveMapping` (`pop_last()` keeping the spare extension page) CI regressions [28-12-2026] Nr 1176 328b5ce

1233. [Done] Fix 64-bit integer and `double` serialization, bounds checks, and write timeout in `src/rpc/barch_rpc.h` [29-12-2026] Nr 1177 e888c48

1234. [Done] Fix short-header spin, pre-check OOM resize, stale-buffer over-read, and bad-call desync in `src/rpc/barch_parser.h` and `barch_session.h` [29-12-2026] Nr 1178 e888c48

1235. [Done] Fix `redis_max_item_len` bypass, non-CRLF bulk stall, and `*0\r\n` pipeline deadlock in `src/rpc/redis_parser.cpp` [29-12-2026] Nr 1179 e888c48

1236. [Done] Flush trailing synchronous error replies behind async batches in `src/rpc/asio_resp_session.h` [29-12-2026] Nr 1180 e888c48

1237. [Done] Check `!ks->is_unloaded()` in `rpc_caller::plain_space()` and truncate `stream` on error in `run_get_batch()` [29-12-2026] Nr 1181 e888c48

1238. [Done] Catch exceptions in `run_asynch_batch()` and server `io_context::run()` loops so workers do not call `std::terminate()` [29-12-2026] Nr 1182 e888c48

1239. [Done] Load TLS files before starting threads and clean up on `server_context` constructor failure [29-12-2026] Nr 1183 e888c48

1240. [Done] Preserve IPv6 protocol/family on accept handoff, report UDS `rpc_impl::do_connect` errors, and store `repl_node.id` in `data_path()` [29-12-2026] Nr 1184 e888c48

1241. [Done] Fix `uring_io.cpp` `get_sqe()` and `wake_op` spins, `recv_op` buffer leak on throw, `send_op` `-EINTR`/`-EAGAIN` retry, and `timer::async_wait()` overwrite [29-12-2026] Nr 1185 e888c48

1242. [Done] Cap armed blocking timeouts in `park::plan_timer()` to prevent `int64_t` and `steady_clock` nanosecond overflow [29-12-2026] Nr 1186 e888c48

1243. [Done] `block_core::by_name()` returned false for `"\x01txlock:"` keys, ignoring `DROP` / `UNLOAD` for parked pessimistic waiters [29-12-2026] Nr 1187 6df0a17

1244. [Done] `tx_locks::release()` cleared `span_blocked` unconditionally while other spans still held locks, losing wakes [29-12-2026] Nr 1188 6df0a17

1245. [Done] Stale `waits[owner]` leaked on non-parking timeout in `tx_locks` and on `TXABORTED` in `rpc_caller::lock_woken()` [29-12-2026] Nr 1189 6df0a17

1246. [Done] Parked read-only `GRAPH` commands did not pass wakes to queued `GRAPH` readers in `rpc_caller::lock_woken()` [29-12-2026] Nr 1190 6df0a17

1247. [Done] `BEGINTX` set `tx->open = true` before allocating `reads` and incrementing `statistics::tx_live` [29-12-2026] Nr 1191 6df0a17

1248. [Done] `LOCK` / `UNLOCK` / `LOCKINFO` overflowed `now + ttl`, allowed non-space whitespace in `owner`, and accepted trailing garbage in `ttl` [29-12-2026] Nr 1192 6df0a17

1249. [Done] `debuggable_server_lock` upgrade paths could self-deadlock, leak `upgrade_write_mtx` on timeout, return unlocked in `upgrade_to_write()`, and lacked TSan annotations [29-12-2026] Nr 1193 6df0a17

1250. [Done] `ks_two` skipped locking `b` when two distinct `key_space` instances shared a canonical name [29-12-2026] Nr 1194 6df0a17

1251. [Done] `tx_versions::layer_shard()` bypassed `tx_overlay_pool_bytes` when returning an unused spare shard [29-12-2026] Nr 1195 6df0a17








1252. [Done] Fixed unlocked `get_size() == 0` auth bypass race, `web` deadlock/password bypass, fail-open admin ACL, and timing leak in `src/auth_api.cpp` [29-12-2026] Nr 1196 930b5a9

1253. [Done] Cleared per-space overrides on `ACL DEL`, rejected `:`/empty usernames, hardened `decode()`, and copied owned keys before delete [29-12-2026] Nr 1197 930b5a9

1254. [Done] Applied per-space ACL overrides in `handle_file()` for the server's own space [29-12-2026] Nr 1198 930b5a9

1255. [Done] Fixed `barch.auth()` session fixation, switched session IDs to CSPRNG, and normalized empty user to `"default"` [29-12-2026] Nr 1199 930b5a9

1256. [Done] Passed global `acl_for_user(user)` instead of space-scoped ACL to `sub.set_acl()` in `call_as_async()` [29-12-2026] Nr 1200 930b5a9

1257. [Done] Fixed dead-server `std::terminate()`, concurrent `HTTP START` race, `server->fail` data race, and startup `pop_vm()` race in `src/http_api.cpp` [29-12-2026] Nr 1201 930b5a9

1258. [Done] Strictly validated HTTP/leader ports (`1..65535`) and `Range` header parsing in `src/http_api.cpp` [29-12-2026] Nr 1202 930b5a9

1259. [Done] Prevented WebSocket `"close"` without `"open"` during `STOP` and rejected CRLF/NUL in `crow_luau` headers, cookies, and redirects [29-12-2026] Nr 1203 930b5a9

1260. [Done] Validated `ready` and `building` chain indices against `chains_for(d.fields).chains.size()` in `src/perm_index.cpp` [29-12-2026] Nr 1204 930b5a9

1261. [Done] Drove send and receive concurrently with `select` in `respprotoerrclosetest.py`, `respoversizetest.py`, and `rpcaudittest.py` to fix Coverage `TimeoutError` and Windows TCP RST reply loss [29-12-2026] Nr 1205 930b5a9

1262. [Done] Fixed Windows `TestRespProtoErrClose` TCP RST reply loss (`shutdown_send` + header-only oversized request) and Fedora `TestMemoryRounds` `barch_work_bytes` drain race [29-12-2026] Nr 1206 af0f2c4

1263. [Done] Waited for `new_leader` with `wait_for(30, ...)` and always disarmed `rebuild_copy.hold` in `finally:` in `test/clusteraudittest.py` [29-12-2026] Nr 1207 af0f2c4

1264. [Done] Spilled `inner_lower_bound_notrace()` past 64 levels and checked `path_increment()`/`increment_trace()` return values [30-12-2026] Nr 1208 5b11d5a

1265. [Done] Fixed `copy_from()` and `set_children()` for sparse `node48`/`node256` layouts, `node256::remove()` occupant leak, `destroy_node()`, and `zip_update()` [30-12-2026] Nr 1209 5b11d5a

1266. [Done] Guarded `depth >= key_len` in `check_prefix()`, `prefix_mismatch()`, and `longest_common_prefix()`, and fixed `index(c, operbits)` bitmasks and null `memchr` [30-12-2026] Nr 1210 5b11d5a

1267. [Done] Fixed `art::raw_iterator(shard)` initialization, `distance()` bugs, `art::values()` decompression, and page-walk step bounds [30-12-2026] Nr 1211 5b11d5a

1268. [Done] Fixed filtered `text_range`/`text_entries` `LIMIT` on plain-only spaces and clamped `limit + offset` against `int64_t` overflow [30-12-2026] Nr 1212 5b11d5a

1269. [Done] Fixed `dictionary_compressor` error cleanup, empty dictionary guard, `dSize` return, tombstone check in `load_holding_lock()`, and `dictionary::set()` serialization [30-12-2026] Nr 1213 5b11d5a

1270. [Done] Cast `char` to `unsigned char` in `src/glob.cpp` `tolower()`/range comparisons and applied `nocase` to bracket escapes [30-12-2026] Nr 1214 5b11d5a


1271. [Done] Fixed `TestTextRange` `"k0015"` filter predicate and `TestBpopThread` `dead`/`live` park ordering race in `test/bstartest.py` [30-12-2026] Nr 1215 fe0fd64


1272. [Done] Marked third-party include directories `SYSTEM`, silenced upstream `Luau`/`zstd` targets, and fixed all barch build warnings across GCC 11/13/15 [30-12-2026] Nr 1216 ea09dab


1273. [Done] Added `*.passed`, `*.held`, and `*.at` to `.gitignore` [30-12-2026] Nr 1217 ea09dab


1274. [Done] Added endianness checks to binary RPC connections (`rpc_server_version` 22), `RETRIEVE`, Raft learner join/ADMIT/reconcile, snapshot catchup, and normal Raft messaging [30-12-2026] Nr 1218 5a6756b


1275. [Done] Held `active_defrag` off during setup in `test/allocatoraudittest.py` section 3 so defrag cannot finish before `max_memory_bytes` is lowered and `defrag_before` is sampled [30-12-2026] Nr 1219 2ce22d2


1276. [Done] Switched `art::search()` to direct optimistic descent, delegated `art::find()` to it, and wired no-trace `art::lower_bound()` to `inner_lower_bound_notrace()` [31-12-2026] Nr 1220 e2fabb4

1277. [Done] Sped up `scratch_container` with direct ART access, paired paging, and O(pages) `reset_keeping_pages()` [31-12-2026] Nr 1221 e2fabb4

1278. [Done] Direct-dispatched `art::search()` and `art::each_leaf()` over `encoded_data` [31-12-2026] Nr 1222 6ad6f01

1279. [Done] Direct-dispatched `iterative_insert()`, `inner_minimum()`, and `longest_common_prefix()` over `encoded_data` [01-01-2027] Nr 1223 9169878

1280. [Done] Direct-dispatched `art::erase()` over `encoded_data` [01-01-2027] Nr 1224 9169878

1281. [Done] Direct-dispatched `art::lower_bound()` (traced and no-trace) and `inner_maximum()` over `encoded_data` [01-01-2027] Nr 1225 9169878

1282. [Done] Fixed `node256::remove()` stale arena reference SIGSEGV (plus sibling ART sites) and `TestBarchLruRecency` pre-pressure warmup/counting race [01-01-2027] Nr 1226 041f6b9

1283. [Done] Added configurable `art::ptr4_max_address` bound, 4-byte `set_leaf`/`set_node` guards, and `TestArtPtr8` covering mixed/pure 8-byte ART operations and save/reload [01-01-2027] Nr 1227 91f0291

1284. [Done] Guarded `queue_file::queue_file()` file descriptor on throw paths and added FD-leak regression test [01-01-2027] Nr 1228 86ab31e

1285. [Done] Numbered RESP parser errors under `redis::parse_error`, counted per-code stats quietly, and exported them via `INFO errors`, `STATS`, and `repl_stats` [01-01-2027] Nr 1229 86ab31e


1286. [Done] Cluster & Raft audit Phase 1: fixed `group_store` snapshot/flush/FD/rewrite bugs, `raft_group` start/stop/confirm_leader bugs, and entry/hook parsing [01-01-2027] Nr 1230 cb8d580

1287. [Done] Cluster & Raft audit Phase 2: fixed `cluster.cpp` commit-thread deadlocks, tx isolation bypasses, `apply_x` filtering/pruning, `machine::commit` replay bugs, and `expire_spreads` re-blocking [01-01-2027] Nr 1231 cb8d580

1288. [Done] Cluster & Raft audit Phase 3: fixed split/rebuild/handoff bugs, added `CLUSTER HANDOFF` auth, fixed `admit`/`remove`/`export`/`join` bugs, and denoised `cluster.cpp` [01-01-2027] Nr 1232 cb8d580


1289. [Done] Queues, Cron & Streams audit Phase 1: fixed cron parser/scheduler bugs, stream_backup/block_stream guards, 0ms duration check, and removed unused circular_queue.h [01-01-2027] Nr 1233 3156d62

1290. [Done] Queues, Cron & Streams audit Phase 2: fixed queue_file validation/reserve/expand/clear/truncate/syscalls/pwritev and mq::queue set_policy/dead repair/empty remove [01-01-2027] Nr 1234 3156d62

1291. [Done] Queues, Cron & Streams audit Phase 3: fixed queue_service consumer shutdown UAF, split-space Raft publish, blocked-delivery STARTED leak, publish_views starvation, settle/timer/backoff bugs, and denoising [01-01-2027] Nr 1235 3156d62

1292. [Done] Fixed Windows CI `TestTxGates` `WinError 32` hold-file sharing race in `src/cluster_api.cpp` (`FILE_SHARE_DELETE` / `filesystem::exists`) and `test/txgatestest.py` [01-01-2027] Nr 1236 3156d62

1293. [Done] Fixed TSan `lock-order-inversion` between `lifecycle_mu()` and `srv_mut()` in `cron::start()` and `mq::start()`/`stop_consumer()` [02-01-2027] Nr 1237 cfc03f3

1294. [Done] Fixed Arch CI `TestCrossSpaceState` `COMPRESS` vs background compression race (TODO 954) in `test/crossspacestatetest.py` [02-01-2027] Nr 1238 2c0967f

1295. [Done] Fixed Saturday 10-round Soak CI OOM kill (`Killed` in `eventually_linearizable`, seed `1798879312`) via `listcheck.keys()`, string interning, streaming `edn()`, and 2s key-bucket rotation in `parallel_driver_lists` [02-01-2027] Nr 1239 1431577

1296. [Done] Increased Soak test diversity across drivers, cluster profiles, faults, split fix, and spare resets [02-01-2027] Nr 1240 1431577

1297. [Done] Fixed `CLUSTER SPLIT` + `CLUSTER REMOVE` handoff stall/self-copy data wipe in `src/cluster/cluster.cpp` and added regression test [02-01-2027] Nr 1241 1431577
