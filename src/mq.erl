-module(mq).

%% MQTT v5 client shared by the OCTA services.
%%
%% Delivery: QoS 0 by default (`default_qos'), as the broker's republish rules
%% are: what a subscriber misses while it is down is gone. What this client
%% does keep is its own side: a message published while the broker is
%% unreachable, or in flight when the connection drops, waits in a bounded
%% queue (`max_queue', oldest dropped first, with a warning) and is sent once
%% the connection is back.
%%
%% Subscriptions are kept in the state and made again on every connect. The
%% session is a clean one by default; `clean_start' false with
%% `session_expiry' seconds (and QoS 1 on the whole path) makes the broker hold
%% messages for a subscriber that is restarting. Messages the broker delivers
%% before the matching `sub/2' wait in the same bounded way and go to the
%% callback once it is registered.
%%
%% Client id: `client_id' with "@" and the node name appended (`client_id_node'
%% true, the default), so the nodes of a cluster sharing one sys.config do not
%% take each other's session over. It has to stay stable across restarts for
%% the persistent session to be found again.

-behaviour(gen_server).

%% API
-export([start_link/0]).
-export([pub/2]).
-export([pub/3]).
-export([sub/2]).

%% emqtt publish callback
-export([publish_result/3]).

%% gen_server callbacks
-export([init/1]).
-export([handle_call/3]).
-export([handle_cast/2]).
-export([handle_info/2]).
-export([handle_continue/2]).
-export([terminate/2]).

-export([match/2]).

-include_lib("kernel/include/logger.hrl").

-define(RECONNECT_INTERVAL, application:get_env(?MODULE, reconnect_interval, 5000)).
-define(MAX_QUEUE, application:get_env(?MODULE, max_queue, 10000)).
-define(PUBLISH_TIMEOUT, application:get_env(?MODULE, publish_timeout, 30000)).

-type callback() :: module() | fun((binary(), binary()) -> term()).
-type message() :: {Topic :: binary(), Payload :: iodata(), QoS :: 0 | 1 | 2}.

-record(state, {
    pid                    :: undefined | pid(),
    opts = []              :: proplists:proplist(),
    is_connected = false   :: boolean(),
    reconnect_timer        :: undefined | reference(),
    subs = []              :: [{Filter :: binary(), callback()}],
    queue = queue:new()    :: queue:queue(message()),
    inflight = #{}         :: #{reference() => message()},
    unrouted = queue:new() :: queue:queue({binary(), binary()})
}).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec pub(binary(), iodata()) -> ok.
pub(Topic, Message) ->
    pub(Topic, Message, application:get_env(?MODULE, default_qos, 0)).

-spec pub(binary(), iodata(), 0 | 1 | 2) -> ok.
pub(Topic, Message, QoS) ->
    gen_server:cast(?MODULE, {pub, {Topic, Message, QoS}}).

%% A topic filter (wildcards and `$share/Group/' allowed) and the callback
%% for the messages it matches: a fun(Topic, Payload) or a module exporting
%% handle_mq_msg/2. Subscribing the same filter again replaces its callback.
-spec sub(binary(), callback()) -> ok.
sub(Topic, Callback) ->
    gen_server:cast(?MODULE, {sub, Topic, Callback}).

%% Runs in the emqtt process once the broker acked (QoS 1, 2) or the message
%% was written to the socket (QoS 0).
publish_result(Owner, Ref, Result) ->
    Owner ! {publish_result, Ref, Result}.

init([]) ->
    process_flag(trap_exit, true),
    Opts = [
        {host, application:get_env(?MODULE, host, "localhost")},
        {port, application:get_env(?MODULE, port, 1883)},
        {keepalive, application:get_env(?MODULE, keepalive, 60)},
        {force_ping, true},
        {proto_ver, v5},
        {clientid, client_id()},
        {clean_start, application:get_env(?MODULE, clean_start, true)},
        {properties, #{'Session-Expiry-Interval' => application:get_env(?MODULE, session_expiry, 0)}}
    ],
    {ok, #state{opts = Opts}, {continue, connect}}.

handle_call(_Req, _From, State) -> {reply, ok, State}.

handle_cast({pub, Msg}, #state{is_connected = false} = State) ->
    {noreply, enqueue(Msg, State)};

handle_cast({pub, Msg}, State) ->
    {noreply, send(Msg, State)};

handle_cast({sub, Topic, Callback}, #state{subs = Subs} = State) ->
    NewState = State#state{subs = lists:keystore(Topic, 1, Subs, {Topic, Callback})},
    case State#state.is_connected of
        true  -> subscribe(Topic, State);
        false -> ok
    end,
    {noreply, replay_unrouted(NewState)}.

handle_info({publish_result, Ref, Result}, #state{inflight = Inflight} = State) ->
    case maps:take(Ref, Inflight) of
        {_Msg, Rest} when Result =:= ok; element(1, Result) =:= ok ->
            {noreply, State#state{inflight = Rest}};
        {{Topic, _, _} = Msg, Rest} ->
            ?LOG_WARNING("publish failed, will retry, topic: ~s, reason: ~p", [Topic, Result]),
            {noreply, State#state{inflight = Rest, queue = queue:in_r(Msg, State#state.queue)}};
        error ->
            %% already requeued when the connection dropped
            {noreply, State}
    end;

handle_info({'EXIT', Pid, Reason}, #state{pid = Pid} = State) ->
    ?LOG_ERROR("connection to MQTT is lost, reason: ~p", [Reason]),
    {noreply, schedule_reconnect(requeue_inflight(State#state{pid = undefined, is_connected = false}))};

handle_info({'EXIT', _Pid, _Reason}, State) ->
    {noreply, State};

handle_info(reconnect, State) ->
    {noreply, State#state{reconnect_timer = undefined}, {continue, connect}};

handle_info({disconnected, ReasonCode, _Properties}, State) ->
    %% the 'EXIT' of the client follows
    ?LOG_WARNING("disconnected by MQTT broker, reason code: ~p", [ReasonCode]),
    {noreply, State};

%{publish,#{dup => false,via => #Port<0.15>,qos => 0,properties => #{},retain => false,topic => <<"bla">>,payload => <<"hello">>,packet_id => undefined,client_pid => <0.271.0>}}
handle_info({publish, #{topic := Topic, payload := Payload}}, State) ->
    case callbacks(Topic, State#state.subs) of
        [] ->
            {noreply, keep_unrouted(Topic, Payload, State)};
        Cbs ->
            lists:foreach(fun(Cb) -> dispatch(Cb, Topic, Payload) end, Cbs),
            {noreply, State}
    end;

handle_info(Msg, State) ->
    ?LOG_WARNING("unexpected message: ~p", [Msg]),
    {noreply, State}.

handle_continue(connect, #state{opts = Opts} = State) ->
    {ok, Pid} = emqtt:start_link(Opts),
    case emqtt:connect(Pid) of
        {ok, _Props} ->
            ?LOG_INFO("connection to MQTT is established, client id: ~s", [proplists:get_value(clientid, Opts)]),
            Connected = State#state{pid = Pid, is_connected = true},
            lists:foreach(fun({Topic, _}) -> subscribe(Topic, Connected) end, State#state.subs),
            {noreply, flush(Connected)};
        {error, Reason} ->
            ?LOG_ERROR("can't connect to MQTT, reason: ~p", [Reason]),
            unlink(Pid),
            catch emqtt:stop(Pid),
            {noreply, schedule_reconnect(State)}
    end.

terminate(_Reason, State) ->
    case is_pid(State#state.pid) of
        true ->
            catch emqtt:disconnect(State#state.pid),
            catch emqtt:stop(State#state.pid);
        false -> ok
    end,
    case queue:len(State#state.queue) + map_size(State#state.inflight) of
        0 -> ok;
        N -> ?LOG_WARNING("stopping with ~p unsent messages", [N])
    end.

%%%===================================================================
%%% Internal
%%%===================================================================

client_id() ->
    ClientId = application:get_env(?MODULE, client_id, <<"mq">>),
    case application:get_env(?MODULE, client_id_node, true) andalso node() =/= nonode@nohost of
        true  -> <<ClientId/binary, "@", (atom_to_binary(node()))/binary>>;
        false -> ClientId
    end.

send({Topic, Payload, QoS} = Msg, #state{pid = Pid, inflight = Inflight} = State) ->
    Ref = make_ref(),
    ok = emqtt:publish_async(
        Pid, Topic, #{}, Payload, [{qos, QoS}], ?PUBLISH_TIMEOUT,
        {fun ?MODULE:publish_result/3, [self(), Ref]}
    ),
    State#state{inflight = Inflight#{Ref => Msg}}.

flush(#state{queue = Queue} = State) ->
    case queue:len(Queue) of
        0 -> ok;
        N -> ?LOG_INFO("sending ~p queued messages", [N])
    end,
    lists:foldl(fun send/2, State#state{queue = queue:new()}, queue:to_list(Queue)).

enqueue({Topic, _, _} = Msg, #state{queue = Queue} = State) ->
    State#state{queue = bounded_in(Msg, Queue, fun() ->
        ?LOG_WARNING("publish queue is full, dropping the oldest message, new topic: ~s", [Topic])
    end)}.

%% In flight when the connection dropped: back to the head of the queue. Refs
%% carry no order, so these may go out in a different order than first sent.
requeue_inflight(#state{inflight = Inflight, queue = Queue} = State) ->
    State#state{inflight = #{}, queue = queue:join(queue:from_list(maps:values(Inflight)), Queue)}.

bounded_in(Item, Queue, OnDrop) ->
    case queue:len(Queue) >= ?MAX_QUEUE of
        true ->
            OnDrop(),
            queue:in(Item, queue:drop(Queue));
        false ->
            queue:in(Item, Queue)
    end.

schedule_reconnect(#state{reconnect_timer = undefined} = State) ->
    State#state{reconnect_timer = erlang:send_after(?RECONNECT_INTERVAL, self(), reconnect)};
schedule_reconnect(State) ->
    State.

subscribe(Topic, #state{pid = Pid}) ->
    case catch emqtt:subscribe(Pid, #{}, [{Topic, [{qos, application:get_env(?MODULE, sub_qos, 0)}]}]) of
        {ok, _Properties, [RC]} when RC =< 2 ->
            ?LOG_INFO("subscribed, topic: ~s", [Topic]);
        Other ->
            ?LOG_ERROR("can't subscribe, topic: ~s, result: ~p", [Topic, Other])
    end.

callbacks(Topic, Subs) ->
    [Cb || {Filter, Cb} <- Subs, match(Filter, Topic)].

dispatch(Cb, Topic, Payload) ->
    try
        case is_function(Cb) of
            true  -> Cb(Topic, Payload);
            false -> erlang:apply(Cb, handle_mq_msg, [Topic, Payload])
        end
    catch
        _:Error:Stack ->
            ?LOG_ERROR("callback failed, topic: ~s, payload: ~p, error: ~p, stack: ~p", [
                Topic, Payload, Error, Stack
            ])
    end.

keep_unrouted(Topic, Payload, #state{unrouted = Unrouted} = State) ->
    State#state{unrouted = bounded_in({Topic, Payload}, Unrouted, fun() ->
        ?LOG_WARNING("no subscriber for topic ~s yet and the buffer is full, dropping the oldest", [Topic])
    end)}.

replay_unrouted(#state{unrouted = Unrouted, subs = Subs} = State) ->
    {Routed, Rest} = lists:partition(
        fun({Topic, _}) -> callbacks(Topic, Subs) =/= [] end,
        queue:to_list(Unrouted)
    ),
    lists:foreach(
        fun({Topic, Payload}) ->
            lists:foreach(fun(Cb) -> dispatch(Cb, Topic, Payload) end, callbacks(Topic, Subs))
        end,
        Routed
    ),
    State#state{unrouted = queue:from_list(Rest)}.

%% MQTT topic filter matching: `+' one level, `#' the rest, `$share/Group/'
%% stripped.
-spec match(binary(), binary()) -> boolean().
match(<<"$share/", Rest/binary>>, Topic) ->
    case binary:split(Rest, <<"/">>) of
        [_Group, Filter] -> match(Filter, Topic);
        _                -> false
    end;
match(Filter, Topic) ->
    match_levels(binary:split(Filter, <<"/">>, [global]), binary:split(Topic, <<"/">>, [global])).

match_levels([<<"#">>], _) -> true;
match_levels([<<"+">> | F], [_ | T]) -> match_levels(F, T);
match_levels([L | F], [L | T]) -> match_levels(F, T);
match_levels([], []) -> true;
match_levels(_, _) -> false.
