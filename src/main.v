module main

import time
import os
import net.urllib
import net.http
import json
import db.redis
import db.pg

struct ApiData {
    endpoint PaymentProcessor
    channel chan WorkerInfo
    mut:
    pg_conn pg.DB
    redis_conn redis.DB
    ok http.Response = http.Response{status_code: 200 status_msg: "OK"}
    not_found http.Response = http.Response{status_code: 404 status_msg: "Not Found"}
    bad_request http.Response = http.Response{status_code: 400 status_msg: "Bad Request"}
    internal_error http.Response = http.Response{status_code: 500 status_msg: "Internal Server Error"}
}

enum PaymentProcessor {
    default
    fallback
}

fn (option PaymentProcessor) str() string {
    return match option {
            .default { os.getenv("DEFAULT") }
            .fallback { os.getenv("FALLBACK") }
    }
}

fn as_payment_processor(data string) PaymentProcessor {
    return match data.trim_space() {
        os.getenv("DEFAULT") { PaymentProcessor.default  }
        os.getenv("FALLBACK") { PaymentProcessor.fallback }
        else { panic("Unable to convert ${data} to PaymentProcessor") }
    }
}

struct HttpHandler implements http.Handler {
    ok http.Response = http.Response{status_code: 200 status_msg: "OK"}
    not_found http.Response = http.Response{status_code: 404 status_msg: "Not Found"}
    bad_request http.Response = http.Response{status_code: 400 status_msg: "Bad Request"}
    internal_error http.Response = http.Response{status_code: 500 status_msg: "Internal Server Error"}
    mut:
    handlers map[string]fn(http.Request, mut ApiData)http.Response
    channel chan PaymentProcessor
    to_req PaymentProcessor
    redis ConnectionPool
    pg pg.ConnectionPool
    worker_channel chan WorkerInfo
}

fn (mut server HttpHandler) handle(request http.Request) http.Response {
    url := urllib.parse(request.url) or {
        println("unable to process request url")
        return server.bad_request
    }
    select {
        server.to_req = <-server.channel {}
        else {  }
    }
    method := server.handlers["${request.method.str()} ${url.path}"] or {
        return server.not_found
    }
    pg_connection := server.pg.acquire() or { return server.internal_error }
    redis_connection := server.redis.acquire() or { return server.internal_error }
    mut arg := ApiData{endpoint: server.to_req, channel: server.worker_channel, pg_conn: pg_connection, redis_conn: redis_connection}
    result := method(request, mut arg)
    server.pg.release(pg_connection)
    server.redis.release(redis_connection)
    return result
}

fn (mut server HttpHandler) register(key string, method fn(http.Request, mut ApiData)http.Response) {
    server.handlers[key] = method
}

struct HealthCheckStatus {
    failing bool
    min_response_time u64 @[json: 'minResponseTime']
}

fn healthcheck(channel chan PaymentProcessor, pool ConnectionPool) {
    println("Healthcheck routine started")
    default := os.getenv("DEFAULT")
    fallback := os.getenv("FALLBACK")
    mut choice := default
    mut min := u64(5_000_000_000)
    mut db := pool.acquire() or { panic("unable to acquire db connection") }
    db.set[string]("best", choice) or { panic("Unable to write to redis database (start)") }
    pool.release(db)
    for {
        db = pool.acquire() or {
            eprintln("WARN: healthcheck failed to acquire redis connection.")
            time.sleep(time.second * 5)
            continue
        }
        if _ := os.getenv_opt("checker") {
            if res := http.get("${default}/payments/service-health") {
                if res.status_code == 200 {
                    status := json.decode(HealthCheckStatus, res.body) or { panic("Unable to decode response from default payment processor. ${err}") }
                    if !status.failing || status.min_response_time <= 1.5 {
                        choice = default
                        min = status.min_response_time
                    }else{
                        choice = fallback
                    }
                }
            }
            if res := http.get("${fallback}/payments/service-health") {
                if res.status_code == 200 {
                    status := json.decode(HealthCheckStatus, res.body) or { panic("Unable to decode response from fallback payment processor. ${err}") }
                    if !status.failing && status.min_response_time < u64((f64(min) * 1.5)) {
                        choice = fallback
                    }
                }
            }
            db.set[string]("best", choice) or { panic("unable to write to redis database") }
        }else{
            result := db.get[string]("best") or { default }
            choice = result
            if choice.trim_space() == "" {
                println("WARN: Failed to read 'best' from Redis or key was empty. Using default.")
                choice = default
            }
        }
        channel <- as_payment_processor(choice)
        pool.release(db)
        time.sleep(time.second * 5)
    }
}

struct ConnectionPool {
    connections chan redis.DB
    config redis.Config
    mut:
    count int
}

fn update_connections(pool ConnectionPool) {
    for {
        if pool.connections.len < pool.count {
            conn := redis.connect(pool.config) or { panic("establishment error") }
            pool.connections <- conn
        }
        time.sleep(time.second * 5)
    }
}

pub fn (pool ConnectionPool) acquire() !redis.DB {
    for _ in 0 .. pool.connections.len {
        mut conn := <-pool.connections or {
            return error('Failed to acquire a connection: pool may be empty')
        }

        conn.cmd('PING') or {
            eprintln('WARN: Stale Redis connection detected, discarding.')
            conn.close() or {}
            continue
        }

        return conn
    }
    return error('Failed to acquire a connection from the pool')
}

pub fn (pool ConnectionPool) release(conn redis.DB) {
    pool.connections <- conn
}

pub fn (pool ConnectionPool) close() {
    for _ in 0 .. pool.connections.len {
        mut conn := <-pool.connections or { break }
        conn.close() or { break }
    }
}

fn new_connection_pool(count int, config redis.Config) !ConnectionPool {
    mut connections := chan redis.DB{cap: count}
    for _ in 0..count {
        connection := redis.connect(config)!
        connections <- connection
    }
    return ConnectionPool { connections, config, count }
}

fn start_workers(channel chan WorkerInfo, mut pool pg.ConnectionPool) {
    worker_count := os.getenv("WORKERS").int()
    for _ in 0..worker_count {
        spawn make_req(channel, mut pool)
    }
}

fn main() {
    channel := chan PaymentProcessor{}
    worker_channel := chan WorkerInfo{cap: 100}
    mut handler := HttpHandler{}
    pool := new_connection_pool(20, redis.Config{ host: os.getenv("REDIS") }) or { panic("Unable to initialize redis connection pool") }
    mut pg_pool := pg.new_connection_pool(pg.Config { host: os.getenv("PG_HOST") user: os.getenv("PG_USER") password: os.getenv("PG_PASSWORD") dbname: os.getenv("PG_DB") }, 20) or { panic("Unable to initialize pg connection pool") }
    start_workers(worker_channel, mut pg_pool)
    handler.pg = pg_pool
    handler.redis = pool
    handler.to_req = as_payment_processor(os.getenv("DEFAULT"))
    handler.channel = channel
    handler.worker_channel = worker_channel
    handler.register("POST /purge-payments", purge_payments)
    handler.register("POST /payments", payments)
    handler.register("GET /payments-summary", payments_summary)
    handler.register("GET /healthcheck", fn(_ http.Request, mut _ ApiData)http.Response { return http.Response{} })
    mut server := http.Server{}
    server.read_timeout = time.second
    server.write_timeout = time.second
    server.handler = handler
    server.addr = os.getenv_opt("ADDR") or { panic("No ADDR env variable") }
    spawn update_connections(pool)
    spawn healthcheck(channel, pool)
    server.listen_and_serve()
}

struct PaymentPayload {
    correlation_id string @[json: 'correlationId']
    amount f64
    requested_at string @[json: 'requestedAt']
}

struct WorkerInfo {
    payload_str string
    payload PaymentPayload
    now time.Time
    endpoint PaymentProcessor
}

fn make_req(channel chan WorkerInfo, mut pool pg.ConnectionPool) {
    for {
        data := <-channel or {
            continue
        }
        payload_str := data.payload_str
        payload := data.payload
        now := data.now
        mut pg_conn := pool.acquire() or { panic("unable to acquire db connection") }
        mut todo := http.Request{}
        todo.url = "${data.endpoint.str()}/payments"
        todo.add_header(http.CommonHeader.content_type, "application/json")
        todo.data = payload_str
        todo.method = http.Method.post
        mut result := todo.do() or {
            panic("request failed")
        }
        mut max_retry := 3
        mut retry := 0
        for result.status_code != 200 && retry < max_retry {
            retry += 1
            result = todo.do() or {
                continue
            }
        }
        db := match data.endpoint {
                .default { "default" }
                .fallback { "fallback" }
        }
        pg_conn.exec_param_many("insert into Transactions values (($1), ($2), ($3), ($4))", [now.format_rfc3339(), payload.correlation_id, payload.amount.str(), db]) or {
            panic("insert failed. ${err}")
        }
        pool.release(pg_conn)
    }
}

fn payments(request http.Request, mut options ApiData) http.Response {
    now := time.utc()
    requested_at := now.format_rfc3339()
    end := request.data.last_index("}") or {
        return http.Response{...options.bad_request, status_msg: "Not json payload"}
    }
    payload_str := "${request.data.substr(0, end)}, \"requestedAt\": \"${requested_at}\"}"
    payload := json.decode(PaymentPayload, payload_str) or {
        return http.Response {...options.bad_request, body: "Json not in format"}
    }
    options.channel <- WorkerInfo { payload_str, payload, now, options.endpoint }
    return options.ok
}

fn purge_payments(request http.Request, mut options ApiData) http.Response {
    options.pg_conn.exec("delete from Transactions") or { panic("unable to purge default") }
    return options.ok
}

struct ProcessDetails {
    total_requests i64 @[json: 'totalRequests']
    total_amount f64 @[json: 'totalAmount']
}

struct PaymentSummary {
    default ProcessDetails
    fallback ProcessDetails
}

fn payments_summary(request http.Request, mut options ApiData) http.Response {
    url := urllib.parse(request.url) or {
        return options.bad_request
    }
    query := url.query()
    now := time.now().unix()
    mut start := time.unix(0).format_rfc3339()
    if from := query.get("from") {
        if _ := time.parse_rfc3339(from) {
            start = from
        }
    }
    mut end := time.utc().format_rfc3339()
    if to := query.get("to") {
        if _ := time.parse_rfc3339(to) {
            end = to
        }
    }
    default_result := options.pg_conn.exec_param_many("select COUNT(*), SUM(amount) from Transactions where (time > ($1) and time < ($2) and db = 'default')", [start.str(), end.str()]) or {
        return options.internal_error
    }[0]
    fallback_result := options.pg_conn.exec_param_many("select COUNT(*), SUM(amount) from Transactions where (time > ($1) and time < ($2) and db = 'fallback')", [start.str(), end.str()]) or {
        return options.internal_error
    }[0]
    default_len := if str := default_result.vals[0] {
        str.int()
    }else{ 0 }
    default_amount := if str := default_result.vals[1] {
        str.f64()
    }else { 0.0 }
    fallback_len := if str := fallback_result.vals[0] {
        str.int()
    }else { 0 }
    fallback_amount := if str := fallback_result.vals[1] {
        str.f64()
    }else { 0.0 }
    default_details := ProcessDetails { default_len, default_amount }
    fallback_details := ProcessDetails { fallback_len, fallback_amount }
    summary := PaymentSummary { default_details, fallback_details }
    return http.Response {
        ...options.ok
        status_msg: "Took ${time.now().unix()-now}"
        body: json.encode(summary)
    }
}
