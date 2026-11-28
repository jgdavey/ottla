(ns ottla.connection
  "A single database connection, opened from a conn-map, that is replaced
  after it fails. Used by listeners and workers, which each need a session
  of their own: the listener for LISTEN, the worker for its group's
  advisory lock.

  After a failure, the next connection is opened no sooner than
  `reconnect-ms` later. `connection!` doesn't wait for that: it returns
  nil until then, and `wait-ms` says how long is left, for callers that
  would rather sleep.

  A connection is meant to be used from one thread at a time. Closing it
  (`.close`, or `ottla.protocols/graceful-shutdown`) and `status` may be
  called from any thread."
  (:require [clojure.tools.logging :as log]
            [ottla.protocols :as p]
            [pg.core :as pg])
  (:import [java.io Closeable]
           [org.pg Connection]))

(set! *warn-on-reflection* true)

(defprotocol IDbConnection
  (connection! [db-conn]
    "The open connection, connecting first if there is none. Returns nil
    while it's too soon after a failure to reconnect, and once closed.
    Throws if connecting fails, and counts that as a failure.")
  (healthy? [db-conn]
    "Whether there is an open connection, and it answers a query.")
  (failed! [db-conn]
    "Report that the connection failed: close it, and reconnect on a later
    `connection!`, once `reconnect-ms` has passed.")
  (wait-ms [db-conn]
    "How long until `connection!` may reconnect: 0 when connected, or when
    a reconnect may be attempted now."))

(defn- now-ms [] (System/currentTimeMillis))

(defn- close-quietly
  [label ^Connection conn]
  (try
    (.close conn)
    (catch Exception e
      (log/debugf e "%s: error closing connection" label))))

;; `state` holds the open connection (or nil), whether it's been closed,
;; when the last failure was (nil once reconnected), and how many times
;; it has reconnected, or tried to.
(deftype DbConnection [conn-map reconnect-ms label state]
  IDbConnection
  (connection! [this]
    (let [{:keys [conn closed? failed-at reconnects]} @state]
      (cond
        closed? nil
        conn conn
        (pos? (wait-ms this)) nil
        :else
        (do
          (when (some? failed-at)
            (log/warnf "%s reconnecting (%d previous attempts)" label reconnects)
            (swap! state update :reconnects inc))
          (let [^Connection new-conn (try
                                       (pg/connect conn-map)
                                       (catch Exception e
                                         (swap! state assoc :failed-at (now-ms))
                                         (throw e)))
                [old] (swap-vals! state (fn [s]
                                          (if (:closed? s)
                                            s
                                            (assoc s :conn new-conn :failed-at nil))))]
            (if (:closed? old)
              ;; Closed while connecting
              (do (close-quietly label new-conn) nil)
              new-conn))))))

  (healthy? [_]
    (let [^Connection conn (:conn @state)]
      (boolean
       (and conn
            (not (.isClosed conn))
            (try
              (pg/query conn "select 1")
              true
              (catch Exception _ false))))))

  (failed! [_]
    (let [[old] (swap-vals! state (fn [s]
                                    (cond-> (assoc s :conn nil)
                                      (and (:conn s) (not (:closed? s))) (assoc :failed-at (now-ms)))))]
      (some->> (:conn old) (close-quietly label))))

  (wait-ms [_]
    (let [{:keys [conn failed-at]} @state]
      (if (or conn (nil? failed-at))
        0
        (max 0 (- (+ failed-at reconnect-ms) (now-ms))))))

  p/IStatus
  (status [_]
    (let [{:keys [conn reconnects]} @state]
      {:connected? (some? conn)
       :reconnects reconnects}))

  ;; Nothing to drain: shutting down closes the connection, and no
  ;; connection is opened after that.
  p/IShutdown
  (graceful-shutdown [_]
    (let [[old] (swap-vals! state assoc :conn nil :closed? true)]
      (some->> (:conn old) (close-quietly label))))

  (shutdown-await [this _await-time-ms]
    (p/graceful-shutdown this))

  Closeable
  (close [this]
    (p/graceful-shutdown this))

  Object
  (toString [_]
    (let [{:keys [conn]} @state]
      (str "#DbConnection{connected? " (some? conn) "}"))))

(defn reconnection-connection
  "A reconnecting connection from `conn-map`. Nothing connects until the
  first `connection!`.
    - `:reconnect-ms` how long to wait after a failure before reconnecting
    - `:label`        names the connection in log messages"
  ^DbConnection [conn-map {:keys [reconnect-ms label]}]
  (assert (map? conn-map) "conn-map must be a connection map")
  (DbConnection. conn-map reconnect-ms label
                 (atom {:conn nil
                        :closed? false
                        :failed-at nil
                        :reconnects 0})))

(defn drop-if-broken!
  "After an error, check the connection, and if it's broken, treat it as
  failed (see `failed!`). Returns true if it was dropped."
  [db-conn]
  (when (and (:connected? (p/status db-conn))
             (not (healthy? db-conn)))
    (failed! db-conn)
    true))
