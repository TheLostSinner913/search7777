#!/usr/bin/env bash
set -euo pipefail

APP_NAME="${APP_NAME:-maersk_search}"
APP_PORT="${APP_PORT:-7777}"
APP_HOME="${APP_HOME:-/opt/maersk_search}"
JAR_NAME="${JAR_NAME:-maersk_search-1.0-SNAPSHOT.jar}"
JAR_PATH="${JAR_PATH:-$APP_HOME/$JAR_NAME}"
PID_FILE="${PID_FILE:-$APP_HOME/$APP_NAME.pid}"
LOG_DIR="${LOG_DIR:-$APP_HOME/logs}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/$APP_NAME.log}"
STOP_TIMEOUT="${STOP_TIMEOUT:-60}"
START_TIMEOUT="${START_TIMEOUT:-90}"

JAVA_OPTS="${JAVA_OPTS:--Xms512m -Xmx2048m -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -Dfile.encoding=UTF-8}"
SPRING_OPTS="${SPRING_OPTS:---spring.profiles.active=dev}"

# 默认使用项目原始并发参数；确有需要时在环境变量中覆盖。
export QUARTZ_THREAD_COUNT="${QUARTZ_THREAD_COUNT:-500}"
export POWERJOB_MAX_LIGHTWEIGHT_TASK_NUM="${POWERJOB_MAX_LIGHTWEIGHT_TASK_NUM:-5000}"
export POWERJOB_MAX_HEAVY_TASK_NUM="${POWERJOB_MAX_HEAVY_TASK_NUM:-5000}"
export POWERJOB_THREAD_COUNT="${POWERJOB_THREAD_COUNT:-5000}"

mkdir -p "$APP_HOME" "$LOG_DIR"

log() {
  printf '%s %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

find_pids() {
  pgrep -f "java .*${JAR_NAME}" || true
}

port_pids() {
  if command -v lsof >/dev/null 2>&1; then
    lsof -ti tcp:"$APP_PORT" || true
  else
    true
  fi
}

stop_app() {
  local pids
  pids="$(find_pids)"
  if [[ -z "$pids" && -f "$PID_FILE" ]]; then
    local pid
    pid="$(cat "$PID_FILE" 2>/dev/null || true)"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      pids="$pid"
    fi
  fi

  if [[ -z "$pids" ]]; then
    log "未发现旧进程，跳过停止步骤"
    rm -f "$PID_FILE"
    return
  fi

  log "发现旧进程，开始优雅停止: $pids"
  kill $pids 2>/dev/null || true

  local waited=0
  while [[ "$waited" -lt "$STOP_TIMEOUT" ]]; do
    local alive=""
    for pid in $pids; do
      if kill -0 "$pid" 2>/dev/null; then
        alive="$alive $pid"
      fi
    done
    if [[ -z "$alive" ]]; then
      log "旧进程已优雅停止"
      rm -f "$PID_FILE"
      return
    fi
    sleep 2
    waited=$((waited + 2))
  done

  log "旧进程在 ${STOP_TIMEOUT}s 内未退出，执行强制停止: $pids"
  kill -9 $pids 2>/dev/null || true
  rm -f "$PID_FILE"
}

check_before_start() {
  if [[ ! -f "$JAR_PATH" ]]; then
    log "启动失败，JAR不存在: $JAR_PATH"
    exit 1
  fi

  local pids
  pids="$(find_pids)"
  if [[ -n "$pids" ]]; then
    log "启动失败，仍存在旧进程: $pids"
    exit 1
  fi

  local port_users
  port_users="$(port_pids)"
  if [[ -n "$port_users" ]]; then
    log "启动失败，端口 $APP_PORT 已被占用，进程: $port_users"
    exit 1
  fi
}

start_app() {
  log "开始启动 $APP_NAME"
  log "JAR: $JAR_PATH"
  log "日志: $LOG_FILE"
  log "并发配置: QUARTZ_THREAD_COUNT=$QUARTZ_THREAD_COUNT, POWERJOB_THREAD_COUNT=$POWERJOB_THREAD_COUNT, POWERJOB_MAX_LIGHTWEIGHT_TASK_NUM=$POWERJOB_MAX_LIGHTWEIGHT_TASK_NUM, POWERJOB_MAX_HEAVY_TASK_NUM=$POWERJOB_MAX_HEAVY_TASK_NUM"

  nohup java $JAVA_OPTS -jar "$JAR_PATH" $SPRING_OPTS >> "$LOG_FILE" 2>&1 &
  local pid=$!
  echo "$pid" > "$PID_FILE"
  log "启动命令已提交，PID: $pid"
}

verify_start() {
  local waited=0
  while [[ "$waited" -lt "$START_TIMEOUT" ]]; do
    local pid
    pid="$(cat "$PID_FILE" 2>/dev/null || true)"
    if [[ -z "$pid" ]] || ! kill -0 "$pid" 2>/dev/null; then
      log "启动失败，进程已退出，请查看日志: $LOG_FILE"
      tail -n 80 "$LOG_FILE" || true
      exit 1
    fi

    if command -v lsof >/dev/null 2>&1 && lsof -ti tcp:"$APP_PORT" >/dev/null 2>&1; then
      log "启动成功，端口 $APP_PORT 已监听，PID: $pid"
      return
    fi

    if grep -q "Started MaerskSearchApplication" "$LOG_FILE" 2>/dev/null; then
      log "启动成功，已检测到 Spring Boot 启动完成日志，PID: $pid"
      return
    fi

    sleep 3
    waited=$((waited + 3))
  done

  log "启动验证超时，请检查日志: $LOG_FILE"
  tail -n 80 "$LOG_FILE" || true
  exit 1
}

case "${1:-restart}" in
  start)
    check_before_start
    start_app
    verify_start
    ;;
  stop)
    stop_app
    ;;
  restart)
    stop_app
    check_before_start
    start_app
    verify_start
    ;;
  status)
    pids="$(find_pids)"
    if [[ -n "$pids" ]]; then
      log "服务运行中，进程: $pids"
    else
      log "服务未运行"
    fi
    ;;
  *)
    log "用法: $0 {start|stop|restart|status}"
    exit 1
    ;;
esac
