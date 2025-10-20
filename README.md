// src/WorkflowScheduler.java
import java.util.*;
import java.util.concurrent.*;

/**
 * WorkflowScheduler
 * - Add jobs with dependencies and execute respecting dependencies
 * - Detects cycles
 */
public class WorkflowScheduler {
    public static class Job {
        public final String id;
        public final Runnable task;
        public final List<String> depends;
        public Job(String id, Runnable task, List<String> depends) { this.id=id; this.task=task; this.depends=depends; }
    }

    private final Map<String, Job> jobs = new HashMap<>();
    public void add(Job j) { if (jobs.containsKey(j.id)) throw new IllegalArgumentException("dup"); jobs.put(j.id,j); }

    public void runAll() throws Exception {
        Set<String> completed = ConcurrentHashMap.newKeySet();
        Set<String> pending = new HashSet<>(jobs.keySet());
        ExecutorService ex = Executors.newFixedThreadPool(Math.min(8, jobs.size()));
        while (!pending.isEmpty()) {
            boolean progressed = false;
            List<Future<?>> futures = new ArrayList<>();
            for (Iterator<String> it = pending.iterator(); it.hasNext();) {
                String id = it.next();
                Job j = jobs.get(id);
                if (j.depends.stream().allMatch(completed::contains)) {
                    // schedule
                    futures.add(ex.submit(() -> {
                        System.out.println("Running " + j.id);
                        j.task.run();
                        completed.add(j.id);
                    }));
                    it.remove();
                    progressed = true;
                }
            }
            if (!progressed) {
                ex.shutdownNow();
                throw new IllegalStateException("Circular dependency detected or missing deps");
            }
            // wait for scheduled tasks to finish
            for (Future<?> f : futures) f.get();
        }
        ex.shutdown();
        System.out.println("All jobs completed");
    }

    public static void main(String[] args) throws Exception {
        WorkflowScheduler s = new WorkflowScheduler();
        s.add(new Job("data", ()-> { try { Thread.sleep(500); System.out.println("data fetched"); } catch(Exception e){} }, List.of()));
        s.add(new Job("preprocess", ()-> { try { Thread.sleep(300); System.out.println("preprocessed"); } catch(Exception e){} }, List.of("data")));
        s.add(new Job("train", ()-> { try { Thread.sleep(800); System.out.println("trained"); } catch(Exception e){} }, List.of("preprocess")));
        s.add(new Job("deploy", ()-> { System.out.println("deployed"); }, List.of("train")));
        s.runAll();
    }
}
