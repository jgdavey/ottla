(ns ottla.listener
  "A LISTEN/NOTIFY connection that can be shared by many consumers.

  The listener runs a single long-lived loop task on an ExecutorService
  (by default one of its own, with a single thread). The loop owns the
  connection, so the connection is never used concurrently. Each pass
  reconciles the LISTENed channels with the current subscriptions, then
  dispatches any pending notifications."
  (:require [clojure.tools.logging :as log]
            [ottla.protocols :as p]
            [ottla.threads :as threads]
            [pg.core :as pg])
  (:import [java.io Closeable]
           [java.util.concurrent CountDownLatch ExecutorService Executors Future TimeUnit]))

(set! *warn-on-reflection* true)

(defprotocol IListener
  (subscribe [listener channel wake-fn]
    "Call `(wake-fn eid)` for each notification on `channel`, where eid is
    the notification payload parsed as a long (nil if it isn't one).
    `(wake-fn nil)` is also called whenever the listener starts listening
    on the channel (initially and after a reconnect), since notifications
    sent before then are lost. Returns a `Subscription`: close it to
    unsubscribe, and see its `status` for whether the listener is currently
    LISTENing on its channel."))

(defn default-exception-handler
  [^Exception e]
  (log/error e "Uncaught exception in listener"))

(defn- parse-eid [message]
  (try (some-> message parse-long)
       (catch Exception _ nil)))

(defn- wake! [f eid exception-handler]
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
        (swap! state assoc :channels wanted)
        ;; Newly added subscriptions get a first "catch-up" wake
        (doseq [ch added
                f (vals (get subs ch))]
          (wake! f nil exception-handler))
        (pg/poll-notifications conn)
        (let [notifications (pg/drain-notifications conn)
              subs (:subs @state)]
          (doseq [{:keys [channel message]} notifications
                  f (vals (get subs channel))]
            (wake! f (parse-eid message) exception-handler))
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
                   reconnect-ms reconnects)
        (swap! state assoc :reconnects reconnects))
      (let [continue?
            (try
              (when (pos? reconnects)
                (Thread/sleep (long reconnect-ms)))
              (with-open [conn ^java.lang.AutoCloseable (pg/connect conn-map)]
                (swap! state assoc :connected? true)
                (listen-loop! conn listener))
              (not (stop? @state))
              (catch InterruptedException _
                false)
              (catch Exception e
                (if (stop? @state)
                  false
                  (do
                    (log/error e "Error in listener")
                    true)))
              (finally
                (swap! state assoc :connected? false :channels #{})))]
        (when continue?
          (recur (inc reconnects)))))))

(deftype Subscription [state channel id closed?]
  p/IStatus
  (status [_]
    (let [closed? @closed?]
      {:state (if closed? :terminated :running)
       :channel channel
       ;; The listener clears :channels whenever it disconnects
       :listening? (and (not closed?)
                        (contains? (:channels @state) channel))}))

  Closeable
  (close [_]
    (when (compare-and-set! closed? false true)
      (swap! state (fn [s]
                     (let [s (update-in s [:subs channel] dissoc id)]
                       (if (empty? (get-in s [:subs channel]))
                         (update s :subs dissoc channel)
                         s))))))

  Object
  (toString [this]
    (str "#Subscription" (pr-str (p/status this)))))

(defrecord Listener [state ^CountDownLatch terminated conn-map listen-min-ms listen-max-ms
                     reconnect-ms exception-handler ^ExecutorService executor close-executor?
                     await-close-ms]
  IListener
  (subscribe [_ channel wake-fn]
    (let [id (Object.)]
      (swap! state update-in [:subs channel] assoc id wake-fn)
      (Subscription. state channel id (atom false))))

  p/IShutdown
  (graceful-shutdown [_]
    ;; There's no work in progress to drain: stop the loop, interrupting
    ;; its sleep. It closes its connection on the way out.
    (let [[old] (swap-vals! state (fn [s]
                                    (cond-> (assoc s :closed? true)
                                      (= :pending (:task s)) (assoc :task :skipped))))]
      ;; A task that never started (e.g. queued on a busy executor) never will
      (when (= :pending (:task old))
        (.countDown terminated)))
    (some-> ^Future (:future @state) (.cancel true))
    (when close-executor?
      (.shutdown executor)))

  (shutdown-await [this await-time-ms]
    (p/graceful-shutdown this)
    (try
      (when-not (.await terminated await-time-ms TimeUnit/MILLISECONDS)
        (log/warnf "Listener didn't stop within %dms" await-time-ms)
        (when close-executor?
          (.shutdownNow executor)))
      (catch InterruptedException _
        (when close-executor?
          (.shutdownNow executor))
        (.interrupt (Thread/currentThread)))))

  p/IStatus
  (status [_]
    (let [{:keys [closed? connected? channels reconnects]} @state]
      {:state (cond
                (zero? (.getCount terminated)) :terminated
                closed? :shutdown
                :else :running)
       :connected? connected?
       :channels channels
       :reconnects reconnects}))

  Closeable
  (close [this]
    (p/shutdown-await this await-close-ms)))

(defn listener? [x]
  (satisfies? IListener x))

(defn start-listener
  "Start a listener. See `ottla.core/start-listener`.

  `:thread-name` (undocumented) names the thread of a listener-owned
  executor."
  [{:keys [conn-map]}
   {:keys [executor listen-min-ms listen-max-ms reconnect-ms exception-handler thread-name
           await-close-ms]
    listen-conn-map :conn-map
    :or {listen-min-ms 10
         listen-max-ms 250
         reconnect-ms 2000
         await-close-ms 1000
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
                  {:state (atom {:subs {}
                                 :closed? false
                                 ;; The loop task: :pending, :running, :done, or :skipped
                                 :task :pending
                                 :connected? false
                                 :channels #{}
                                 :reconnects 0})
                   :terminated (CountDownLatch. 1)
                   :conn-map conn-map
                   ;; Never start above the ceiling (e.g. a small max means "fixed delay")
                   :listen-min-ms (min listen-min-ms listen-max-ms)
                   :listen-max-ms listen-max-ms
                   :reconnect-ms reconnect-ms
                   :exception-handler exception-handler
                   :executor executor
                   :close-executor? close-executor?
                   :await-close-ms await-close-ms})
        {:keys [state ^CountDownLatch terminated]} listener
        task (fn []
               ;; Unless shut down before it started
               (when (= :pending (:task (first (swap-vals! state (fn [s]
                                                                   (cond-> s
                                                                     (= :pending (:task s)) (assoc :task :running)))))))
                 (try
                   (run-listener! listener)
                   (finally
                     (swap! state assoc :task :done)
                     (.countDown terminated)))))]
    (swap! state assoc :future (.submit executor ^Runnable task))
    listener))
