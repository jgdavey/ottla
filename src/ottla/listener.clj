(ns ottla.listener
  "A LISTEN/NOTIFY connection that can be shared by many consumers.

  The listener runs a single long-lived loop task on an ExecutorService
  (by default one of its own, with a single thread). The loop owns the
  connection, so the connection is never used concurrently. Each pass
  reconciles the LISTENed channels with the current subscriptions, then
  dispatches any pending notifications."
  (:require [clojure.tools.logging :as log]
            [ottla.threads :as threads]
            [pg.core :as pg])
  (:import [java.io Closeable]
           [java.util.concurrent ExecutorService Executors Future]))

(set! *warn-on-reflection* true)

(defprotocol IListener
  (subscribe [listener channel wake-fn]
    "Call `(wake-fn eid)` for each notification on `channel`, where eid is
    the notification payload parsed as a long (nil if it isn't one).
    `(wake-fn nil)` is also called whenever the listener starts listening
    on the channel (initially and after a reconnect), since notifications
    sent before then are lost. Returns a Closeable that unsubscribes."))

(defn default-exception-handler
  [^Exception e]
  (log/error e "Uncaught exception in listener"))

(defn- parse-eid [message]
  (try (some-> message parse-long)
       (catch Exception _ nil)))

(defn- wake! [exception-handler f eid]
  (try
    (f eid)
    (catch Exception e
      (exception-handler e))))

(defn- stop? [{:keys [closed?]}]
  (or closed?
      (.isInterrupted (Thread/currentThread))))

(defn- listen-loop!
  "Listen on `conn` until stopped or the connection fails. Each pass
  LISTENs/UNLISTENs to match subscriptions, waking the subscribers of
  newly LISTENed channels, then dispatches pending notifications. Sleeps
  between passes with adaptive backoff: `listen-min-ms` right after
  activity, doubling while idle up to `listen-max-ms`."
  [conn {:keys [state listen-min-ms listen-max-ms exception-handler]}]
  (loop [listening #{}
         delay-ms listen-min-ms]
    (when-not (stop? @state)
      (let [subs (:subs @state)
            wanted (set (keys subs))
            added (remove listening wanted)]
        (doseq [ch added] (pg/listen conn ch))
        (doseq [ch (remove wanted listening)] (pg/unlisten conn ch))
        (doseq [ch added
                f (vals (get subs ch))]
          (wake! exception-handler f nil))
        (pg/poll-notifications conn)
        (let [notifications (pg/drain-notifications conn)
              subs (:subs @state)]
          (doseq [{:keys [channel message]} notifications
                  f (vals (get subs channel))]
            (wake! exception-handler f (parse-eid message)))
          (let [next-delay (if (seq notifications)
                             listen-min-ms
                             (min listen-max-ms (* 2 delay-ms)))]
            (Thread/sleep (long next-delay))
            (recur wanted next-delay)))))))

(defn- run-listener!
  "The listener's task: connect and listen, reconnecting after failures,
  until the listener is closed or the thread is interrupted."
  [{:keys [state conn-map reconnect-ms] :as listener}]
  (loop [reconnects 0]
    (when-not (stop? @state)
      (when (pos? reconnects)
        (log/warnf "Listener disconnected, reconnecting in %dms (%d previous attempts)"
                   reconnect-ms reconnects))
      (let [continue?
            (try
              (when (pos? reconnects)
                (Thread/sleep (long reconnect-ms)))
              (with-open [conn ^java.lang.AutoCloseable (pg/connect conn-map)]
                (listen-loop! conn listener))
              (not (stop? @state))
              (catch InterruptedException _
                false)
              (catch Exception e
                (if (stop? @state)
                  false
                  (do
                    (log/error e "Error in listener")
                    true))))]
        (when continue?
          (recur (inc reconnects)))))))

(defrecord Listener [state conn-map listen-min-ms listen-max-ms reconnect-ms
                     exception-handler ^ExecutorService executor close-executor?]
  IListener
  (subscribe [_ channel wake-fn]
    (let [id (Object.)]
      (swap! state update-in [:subs channel] assoc id wake-fn)
      (reify Closeable
        (close [_]
          (swap! state (fn [s]
                         (let [s (update-in s [:subs channel] dissoc id)]
                           (if (empty? (get-in s [:subs channel]))
                             (update s :subs dissoc channel)
                             s))))))))

  Closeable
  (close [_]
    (swap! state assoc :closed? true)
    ;; Interrupt the loop's sleep; it closes its connection on the way out
    (some-> ^Future (:future @state) (.cancel true))
    (when close-executor?
      (.shutdownNow executor))))

(defn listener? [x]
  (satisfies? IListener x))

(defn start-listener
  "Start a listener. See `ottla.core/start-listener`.

  `:thread-name` (undocumented) names the thread of a listener-owned
  executor."
  [{:keys [conn-map]}
   {:keys [executor listen-min-ms listen-max-ms reconnect-ms exception-handler thread-name]
    listen-conn-map :conn-map
    :or {listen-min-ms 2
         listen-max-ms 250
         reconnect-ms 2000
         exception-handler default-exception-handler
         thread-name "ottla-listener"}}]
  (let [conn-map (or listen-conn-map conn-map)
        _ (assert (map? conn-map) "conn-map must be a connection map")
        _ (assert (or (nil? executor) (instance? ExecutorService executor))
                  ":executor must be a java.util.concurrent.ExecutorService")
        close-executor? (nil? executor)
        ^ExecutorService executor (or executor
                                      (Executors/newSingleThreadExecutor
                                       (threads/thread-factory thread-name)))
        listener (map->Listener
                  {:state (atom {:subs {} :closed? false})
                   :conn-map conn-map
                   ;; Never start above the ceiling (e.g. a small max means "fixed delay")
                   :listen-min-ms (min listen-min-ms listen-max-ms)
                   :listen-max-ms listen-max-ms
                   :reconnect-ms reconnect-ms
                   :exception-handler exception-handler
                   :executor executor
                   :close-executor? close-executor?})]
    (swap! (:state listener) assoc :future
           (.submit executor ^Runnable (fn [] (run-listener! listener))))
    listener))
