package util.thread;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 改进的定时任务调度器
 */
public class MyAdvancedSchedulerB {
	// 资源管理
	private final PriorityBlockingQueue<ScheduledTask> taskQueue = new PriorityBlockingQueue<>();
	private final ExecutorService workerPool;
	private final AtomicLong taskIdCounter = new AtomicLong(0);
	private final ReentrantLock lock = new ReentrantLock();
	private final Condition newTaskArrived = lock.newCondition();
	// 状态管理
	private volatile boolean isRunning = true;
	private final Thread schedulerThread;

	/**
	 * 构造函数
	 * @param poolSize 线程池数量
	 */
	public MyAdvancedSchedulerB(int poolSize) {
		this.workerPool = Executors.newFixedThreadPool(poolSize);
		this.schedulerThread = new Thread(this::runScheduler, "Scheduler-Thread");
		this.schedulerThread.setDaemon(true); // 可选：设置为守护线程
	}

	//启动调度器
	public void start() {
		schedulerThread.start();
	}


	//私有调度循环
	private void runScheduler() {
		while (isRunning) {
			try {
				processNextTask();
			} catch (InterruptedException e) {
				if (isRunning) {
					Thread.currentThread().interrupt();
					break;
				}
				// 正常关闭时的中断，忽略
			}
		}
	}

	/**
	 * 添加一个一次性任务
	 *
	 * @param delay 初始延迟时间
	 * @param unit  时间单位
	 * @param task  任务
	 * @return 任务ID
	 */
	public long scheduleOnce(long delay, TimeUnit unit, Runnable task) {
		//生成执行时间和ID
		long now = System.currentTimeMillis();
		long executeTime = now + unit.toMillis(delay);
		long taskId = taskIdCounter.incrementAndGet();
		//创建一次性任务
		ScheduledTask scheduledTask = new ScheduledTask(taskId, task, executeTime, 0, null);
		lock.lock();
		try {
			// 在加锁的情况下将任务加入队列
			taskQueue.offer(scheduledTask);
			// 关键逻辑：如果新任务是新的队首任务(即执行时间最早)
			// 或者队列之前是空的，那么需要唤醒可能正在等待的调度线程
			ScheduledTask currentHead = taskQueue.peek();
			if (currentHead != null && currentHead.taskId == scheduledTask.taskId) {
				newTaskArrived.signal(); // 唤醒调度线程
			}
		} finally {
			lock.unlock();
		}
		return taskId;
	}

	/**
	 * 添加一个周期性任务
	 *
	 * @param initialDelay 初始延迟时间
	 * @param period       周期时间
	 * @param unit         时间单位
	 * @param task         任务
	 * @return
	 */
	public long scheduleAtFixedRate(long initialDelay, long period, TimeUnit unit, Runnable task) {
		//生成执行时间和ID
		long now = System.currentTimeMillis();
		long firstExecuteTime = now + unit.toMillis(initialDelay);
		long periodMillis = unit.toMillis(period);
		long taskId = taskIdCounter.incrementAndGet();
		//创建周期性任务
		ScheduledTask scheduledTask = new ScheduledTask(taskId, task, firstExecuteTime, periodMillis, TimeUnit.MILLISECONDS);
		lock.lock();
		try {
			taskQueue.offer(scheduledTask);
			ScheduledTask currentHead = taskQueue.peek();
			if (currentHead != null && currentHead.taskId == scheduledTask.taskId) {
				newTaskArrived.signal();
			}
		} finally {
			lock.unlock();
		}
		return taskId;
	}

	/**
	 * 获取下一个任务并执行
	 */
	private void processNextTask() throws InterruptedException {
		ScheduledTask currentTask = null;
		lock.lock();
		try {
			//获取队首任务
			currentTask = taskQueue.peek();
			if (currentTask == null) {
				//队列为空 释放锁后等待直到 唤醒
				//Condition.await()
				//1. 释放当前线程持有的锁
				//2. 使当前线程进入等待状态
				//3. 被唤醒后重新获取锁
				//4. 继续执行
				newTaskArrived.await();
				return; //被唤醒后重新循环
			}
			long now = System.currentTimeMillis();
			long sleepTime = currentTask.nextExecuteTime - now;
			if (sleepTime <= 0) {
				//时间已到 取出任务
				currentTask = taskQueue.poll();
			} else {
				//时间未到 等待指定的时间或被新任务唤醒
				//awaitNanos会在 超时 唤醒 时返回
				newTaskArrived.awaitNanos(TimeUnit.MILLISECONDS.toNanos(sleepTime));
				return; //都重新检查队列
			}
		} finally {
			lock.unlock();
		}
		// 执行取出的任务（在锁外执行，避免阻塞队列操作）
		if (currentTask != null) {
			processTask(currentTask);
		}
	}
	/**
	 * 处理任务
	 * @param currentTask 执行任务
	 */
	private void processTask(ScheduledTask currentTask) {
		workerPool.submit(currentTask.task);
		// 处理周期性任务
		if (currentTask.period > 0) {
			long newExecuteTime = System.currentTimeMillis() + currentTask.period;
			ScheduledTask nextTask = new ScheduledTask(
					currentTask.taskId,
					currentTask.task,
					newExecuteTime,
					currentTask.period,
					currentTask.periodUnit
			);
			lock.lock();
			try {
				taskQueue.offer(nextTask);
				ScheduledTask newHead = taskQueue.peek();
				if (newHead != null && newHead.taskId == nextTask.taskId) {
					newTaskArrived.signal();
				}
			} finally {
				lock.unlock();
			}
		}
	}

	//正常关闭
	public void shutdown() {
		isRunning = false;
		schedulerThread.interrupt();
		workerPool.shutdown();
	}

	//立即关闭
	public void shutdownNow() {
		isRunning = false;
		schedulerThread.interrupt();
		workerPool.shutdownNow();
	}

	/**
	 * 定时任务记录类 用于创建不可变的数据载体类
	 * @param taskId          任务ID
	 * @param task            任务
	 * @param nextExecuteTime 下次执行时间
	 * @param period          周期
	 * @param periodUnit      周期单位
	 */
	private record ScheduledTask(long taskId, Runnable task, long nextExecuteTime, long period,
	                             TimeUnit periodUnit) implements Comparable<ScheduledTask> {
		@Override
		public int compareTo(ScheduledTask other) {
			return Long.compare(this.nextExecuteTime, other.nextExecuteTime);
		}
	}
}

