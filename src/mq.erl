-module(mq).

-behaviour(gen_server).

%% API
-export([start_link/0]).
-export([pub/2]).
-export([pub/3]).
-export([sub/2]).

%% gen_server callbacks
-export([init/1]).
-export([handle_call/3]).
-export([handle_cast/2]).
-export([handle_info/2]).
-export([handle_continue/2]).
-export([terminate/2]).

-include_lib("kernel/include/logger.hrl").

-record(state, {
    pid                  :: undefined | pid(),
    opts = []            :: proplists:proplist(),
    is_connected = false :: boolean(),
    callback = undefined :: undefined | module() | function()
}).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

pub(Topic, Message) ->
    pub(Topic, Message, 0).

pub(Topic, Message, QoS) ->
    gen_server:cast(?MODULE, {pub, Topic, Message, QoS}).

sub(Topic, Callback) ->
    gen_server:cast(?MODULE, {sub, Topic, Callback}).

init([]) ->
    process_flag(trap_exit, true),
    Opts = [
        {host, application:get_env(?MODULE, host, "localhost")},
        {port, application:get_env(?MODULE, port, 1883)},
        {keepalive, application:get_env(?MODULE, keepalive, 60)},
        {force_ping, true},
        {proto_ver, v5},
        {clientid, application:get_env(?MODULE, client_id, <<"mq">>)}
    ],
    {ok, #state{opts = Opts}, {continue, connect}}.

handle_call(_Req, _From, State) -> {reply, ok, State}.

handle_cast({pub, _Topic, _Message, _QoS}, State) when State#state.is_connected =:= false ->
    {noreply, State, 5000};

handle_cast({pub, Topic, Message, QoS}, State) ->
    PubOpts = [
        {qos, QoS}
    ],
    emqtt:publish(State#state.pid, Topic, #{}, Message, PubOpts),
    {noreply, State};

handle_cast({sub, Topic, Callback}, State) ->
    {ok, _Properties, _ReasonCodes} = emqtt:subscribe(State#state.pid, #{}, [{Topic, []}]),
    {noreply, State#state{callback = Callback}}.

handle_info({'EXIT', _Pid, _Reason}, State) ->
    {noreply, State#state{is_connected = false}, 5000};
handle_info(timeout, State) ->
    {noreply, State, {continue, connect}};

%{publish,#{dup => false,via => #Port<0.15>,qos => 0,properties => #{},retain => false,topic => <<"bla">>,payload => <<"hello">>,packet_id => undefined,client_pid => <0.271.0>}}
handle_info({publish, #{topic := Topic, payload := Payload}}, #state{callback = Cb} = State) ->
    try
        case is_function(Cb) of
            true -> Cb(Topic, Payload);
            false ->
                erlang:apply(Cb, handle_mq_msg, [Topic, Payload])
        end
    catch
        _:Error:Stack ->
            ?LOG_ERROR("callback failed, topic: ~s, payload: ~p, error: ~p, stack: ~p", [
                Topic, Payload, Error, Stack
            ])
    end,
    {noreply, State};

handle_info(Msg, State) ->
    ?LOG_WARNING("unexpected message: ~p", [Msg]),
    {noreply, State}.

handle_continue(connect, #state{opts = Opts} = State) ->
    {ok, Pid} = emqtt:start_link(Opts),
    case emqtt:connect(Pid) of
        {ok, _Props} ->
            ?LOG_INFO("connection to MQTT is established"),
            {noreply, State#state{pid = Pid, is_connected = true}};
        {error, Reason} ->
            ?LOG_ERROR("can't connect to MQTT, reason: ~p~n", [Reason]),
            {noreply, State, 5000}
    end.

terminate(_Reason, State) ->
    case is_pid(State#state.pid) of
        true ->
            emqtt:disconnect(State#state.pid),
            emqtt:stop(State#state.pid);
        false -> ok
    end.
