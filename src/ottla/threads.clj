(ns ottla.threads
  (:import [java.util.concurrent Executors ScheduledExecutorService ThreadFactory]
           [java.util.concurrent.atomic AtomicInteger]))

(set! *warn-on-reflection* true)

(defn thread-factory
  "A ThreadFactory producing daemon threads named `<name>-<n>`."
  ^ThreadFactory [^String name]
  (let [counter (AtomicInteger.)]
    (reify ThreadFactory
      (newThread [_ r]
        (doto (Thread. r (str name "-" (.getAndIncrement counter)))
          (.setDaemon true))))))

(defn scheduler
  "A single-threaded ScheduledExecutorService with daemon threads named
  after `name`."
  ^ScheduledExecutorService [^String name]
  (Executors/newSingleThreadScheduledExecutor (thread-factory name)))
