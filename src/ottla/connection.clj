(ns ottla.connection
  "A single database connection, opened from a conn-map, that is replaced
  after it fails. Used by listeners and workers, which each need a session
  of their own: the listener for LISTEN, the worker for its group's
  advisory lock.

  After a failure, the next connection is opened no sooner than
  `reconnect-ms` later. `connection!` doesn't wait for that: it returns
  nil until then, and `wait-ms` says how long is left, for callers that
  would rather sleep.

  A connection is meant to be used from one thread at a time. `close!`
  and `status` may be called from any thread."
  (:require [clojure.tools.logging :as log]
            [pg.core :as pg])
  (:import [org.pg Connection]))

(set! *warn-on-reflection* true)

(defn reconnecting
  "A reconnecting connection from `conn-map`. Nothing connects until the
  first `connection!`.
    - `:reconnect-ms` how long to wait after a failure before reconnecting
    - `:label`        names the connection in log messages"
  [conn-map {:keys [reconnect-ms label]}]
  (assert (map? conn-map) "conn-map must be a connection map")
  {:conn-map conn-map
   :reconnect-ms reconnect-ms
   :label label
   :state (atom {:conn nil
                 :closed? false
                 :failed-at nil
                 :reconnects 0})})

(defn- now-ms [] (System/currentTimeMillis))

(defn wait-ms
  "How long until `connection!` may reconnect: 0 when connected, or when a
  reconnect may be attempted now."
  [{:keys [state reconnect-ms]}]
  (let [{:keys [conn failed-at]} @state]
    (if (or conn (nil? failed-at))
      0
      (max 0 (- (+ failed-at reconnect-ms) (now-ms))))))

(defn connection!
  "The open connection, connecting first if there is none. Returns nil
  while it's too soon after a failure to reconnect, and once closed.
  Throws if connecting fails, and counts that as a failure."
  ^Connection [{:keys [state conn-map label] :as rc}]
  (let [{:keys [conn closed? failed-at reconnects]} @state]
    (cond
      closed? nil
      conn conn
      (pos? (wait-ms rc)) nil
      :else
      (let [reconnect? (some? failed-at)]
        (when reconnect?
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
            (do (.close new-conn) nil)
            new-conn))))))

(defn- healthy?
  "Whether `conn` is open and answers a query."
  [^Connection conn]
  (and (not (.isClosed conn))
       (try
         (pg/query conn "select 1")
         true
         (catch Exception _ false))))

(defn- close-quietly
  [label ^Connection conn]
  (try
    (.close conn)
    (catch Exception e
      (log/debugf e "%s: error closing connection" label))))

(defn failed!
  "Report that the connection failed: close it, and reconnect on a later
  `connection!`, once `reconnect-ms` has passed."
  [{:keys [state label]}]
  (let [[old] (swap-vals! state (fn [s]
                                  (cond-> (assoc s :conn nil)
                                    (and (:conn s) (not (:closed? s))) (assoc :failed-at (now-ms)))))]
    (some->> (:conn old) (close-quietly label))))

(defn drop-if-broken!
  "After an error, check the connection, and if it's broken, treat it as
  failed (see `failed!`). Returns true if it was dropped."
  [{:keys [state] :as rc}]
  (let [{:keys [conn]} @state]
    (when (and conn (not (healthy? conn)))
      (failed! rc)
      true)))

(defn close!
  "Close the connection, if open. No connection is opened after this."
  [{:keys [state label]}]
  (let [[old] (swap-vals! state assoc :conn nil :closed? true)]
    (some->> (:conn old) (close-quietly label))))

(defn status
  "`:connected?`, and `:reconnects`: how many times it has reconnected
  (or tried to) after a failure."
  [{:keys [state]}]
  (let [{:keys [conn reconnects]} @state]
    {:connected? (some? conn)
     :reconnects reconnects}))
