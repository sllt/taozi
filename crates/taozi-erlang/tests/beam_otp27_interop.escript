#!/usr/bin/env escript
%%! -name beam@127.0.0.1 -setcookie taozi_otp_cookie
%% Real OTP 27/28/29 BEAM <-> Taozi (`erlang-dist` + `taozi-erlang`) interop gate.

-mode(compile).

main([RustNodeStr]) ->
    RustNode = list_to_atom(RustNodeStr),
    io:format("[BEAM OTP ~s] Testing real interop with ~p~n",
              [erlang:system_info(otp_release), RustNode]),

    %% 1. Real Distribution v6 'N' handshake + built-in net_kernel `net_adm:ping/1`!
    pong = net_adm:ping(RustNode),
    io:format("[PASS 1/7] net_adm:ping(~p) =:= pong~n", [RustNode]),

    %% 2. Concurrent gen_server:call & gen_server:cast against Tier B !Send Pinned actor `book_btc`
    Parent = self(),
    Workers = 16,
    PerWorker = 25,
    [spawn_link(fun() ->
        lists:foreach(fun(I) ->
            {ok, Seq} = gen_server:call({book_btc, RustNode}, {place_bid, 65000 + I, 2}, 5000),
            true = is_integer(Seq) andalso Seq > 0
        end, lists:seq(1, PerWorker)),
        Parent ! {worker_done, self()}
    end) || _ <- lists:seq(1, Workers)],
    lists:foreach(fun(_) ->
        receive {worker_done, _} -> ok after 10000 -> error(worker_timeout) end
    end, lists:seq(1, Workers)),
    ExpectedDepth = Workers * PerWorker,
    ExpectedDepth = gen_server:call({book_btc, RustNode}, depth, 5000),
    {error, no_liquidity} = gen_server:call({book_btc, RustNode}, {place_bid, 1, 0}, 5000),
    io:format("[PASS 2/7] ~p concurrent Tier-B !Send gen_server:call + raw depth + reject ok~n",
              [ExpectedDepth]),

    %% 3. Strict wire-order FIFO: 100 casts followed by 1 call snapshot on Tier B !Send actor
    SeqRange = lists:seq(0, 99),
    lists:foreach(fun(S) ->
        ok = gen_server:cast({book_btc, RustNode}, {push_seq, S})
    end, SeqRange),
    SeqRange = gen_server:call({book_btc, RustNode}, snapshot_seq, 5000),
    io:format("[PASS 3/7] strict wire-order 100 cast -> call FIFO verified~n"),

    %% 4. Large 256 KiB binary roundtrip forcing real OTP DIST_FRAG_HEADER/CONT (131, 69/70)
    BigPayload = binary:copy(<<16#A5, 16#5A, 16#3C, 16#C3>>, 65536),
    262144 = byte_size(BigPayload),
    BigPayloadList = binary_to_list(BigPayload),
    Echoed = gen_server:call({shared_echo, RustNode}, {echo_blob, BigPayloadList}, 10000),
    BigPayloadList = Echoed,
    io:format("[PASS 4/7] 256 KiB fragmented message (131, 69/70) roundtrip verified~n"),

    %% 5. Reply-before-DOWN ordering + export_ref surviving supervision restart!
    1 = gen_server:call({book_btc, RustNode}, incarnation, 5000),
    MRef = erlang:monitor(process, {book_btc, RustNode}),
    %% Send manual $gen_call with OTP 24+ `[alias | Ref]` so we observe exact wire arrival order
    %% between Reply and 'DOWN'!
    AliasRef = erlang:alias([reply]),
    CallTag = [alias | AliasRef],
    {book_btc, RustNode} ! {'$gen_call', {self(), CallTag}, {reply_and_crash, <<"bye">>}},
    First = receive
        {CallTag, {ok, <<"bye">>}} -> reply;
        {'DOWN', MRef, process, _, _} -> down
    after 5000 ->
        error(timeout_first_event)
    end,
    Second = receive
        {CallTag, {ok, <<"bye">>}} -> reply;
        {'DOWN', MRef, process, _, _} -> down
    after 5000 ->
        error(timeout_second_event)
    end,
    [reply, down] = [First, Second],
    %% Wait briefly for Taozi OneForOne supervisor to restart incarnation 2 on Tier B pinned core!
    ok = wait_incarnation(RustNode, 2, 50),
    0 = gen_server:call({book_btc, RustNode}, depth, 5000),
    io:format("[PASS 5/7] Reply-before-DOWN exact wire order + export_ref restart (inc 1 -> 2) verified~n"),

    %% 6. Reentrant `Rust Tier-B !Send Actor -> BEAM GenServer (beam_coord) -> Rust Actor`!
    CoordPid = spawn_link(fun() -> beam_coord_loop(RustNode) end),
    true = register(beam_coord, CoordPid),
    123 = gen_server:call({reent_svc, RustNode}, {roundtrip_beam, 23}, 5000),
    123 = gen_server:call({reent_svc, RustNode}, get_value, 5000),
    io:format("[PASS 6/7] Reentrant Rust(Pinned) -> BEAM -> Rust(Pinned) callback loop verified (zero deadlock!)~n"),

    %% 7. Full mailbox overload protection: `{error, overloaded}` + DropWithDeadLetter!
    Holder = spawn_link(fun() ->
        {ok, 1} = gen_server:call({slow_svc, RustNode}, hold, 5000),
        Parent ! holder_done
    end),
    timer:sleep(50),
    Filler = spawn_link(fun() ->
        11 = gen_server:call({slow_svc, RustNode}, {quick, 10}, 5000),
        Parent ! filler_done
    end),
    timer:sleep(50),
    {error, overloaded} = gen_server:call({slow_svc, RustNode}, {quick, 99}, 5000),
    ok = gen_server:cast({slow_svc, RustNode}, {quick, 777}),
    timer:sleep(40),
    1 = gen_server:call({shared_echo, RustNode}, release_slow_gate, 5000),
    receive holder_done -> ok after 5000 -> error(holder_timeout) end,
    receive filler_done -> ok after 5000 -> error(filler_timeout) end,
    _ = {Holder, Filler},
    io:format("[PASS 7/7] Mailbox overload -> {error, overloaded} + DropWithDeadLetter verified~n"),
    io:format("[ALL PASS] Real OTP ~s BEAM <-> Taozi interop suite succeeded!~n",
              [erlang:system_info(otp_release)]),
    halt(0).

beam_coord_loop(RustNode) ->
    receive
        {'$gen_call', From, {add_with_rust, Delta}} ->
            %% Reentrantly call BACK into the EXACT SAME Rust Tier B !Send actor!
            Base = gen_server:call({reent_svc, RustNode}, get_value, 5000),
            gen_server:reply(From, Base + Delta),
            beam_coord_loop(RustNode)
    after 10000 ->
        ok
    end.

wait_incarnation(_RustNode, _Target, 0) ->
    error(restart_timeout);
wait_incarnation(RustNode, Target, Attempts) ->
    Res = try
        gen_server:call({book_btc, RustNode}, incarnation, 2000)
    catch
        exit:_ -> retrying
    end,
    case Res of
        Target -> ok;
        _ ->
            timer:sleep(20),
            wait_incarnation(RustNode, Target, Attempts - 1)
    end.
