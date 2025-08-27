package util.thread;

import java.util.Collection;
import java.util.Comparator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.locks.LockSupport;
/**
 * 定时任务
 */
public class MyAdvancedSchedulerA {
	//任务调度器
	//1. 维护任务优先级队列
	//2. 监控任务执行时间
	//3. 唤醒和执行到期任务
	private final Trigger trigger = new Trigger();
	//线程池 用来实际执行任务
	private final ExecutorService executorService = Executors.newFixedThreadPool(10);
	/**
	 * 添加定时任务
	 * @param task 要执行的任务
	 * @param startTime 延迟开始时间(毫秒)
	 * @param delay 执行间隔(毫秒)，0表示单次任务
	 */
	void schedule(Runnable task,long startTime,long delay){
		MyJob myJob =new MyJob();
		myJob.setTask(task);
		myJob.setStartTime(System.currentTimeMillis()+startTime);
		myJob.setDelay(delay);
		trigger.jobHeap.offer(myJob);
		trigger.wakeUp();
	}

	class Trigger{
		//任务优先级堆队列 按执行时间排序
		private final PriorityBlockingQueue<MyJob> jobHeap = new PriorityBlockingQueue<>(
				(Collection) Comparator.comparingLong(MyJob::getStartTime)
		);
		//调度线程 持续监控和执行任务
		Thread thread = new Thread(()->{
			while(true){
				while(jobHeap.isEmpty()){
					//队列为空时等待新任务
					LockSupport.park();
				}
				//获取队首最近要执行的任务
				MyJob latelyJob = jobHeap.peek();
				long currentTime = System.currentTimeMillis();
				//任务到期
				if(latelyJob.getStartTime() < currentTime){
					//获取头元素
					latelyJob = jobHeap.poll();
					//添加到线程池
					executorService.execute(latelyJob.getTask());
					//如果是周期性任务 重新创建定时任务并加入
					if(latelyJob.getDelay() > 0){
						MyJob nextJob = new MyJob();
						nextJob.setTask(latelyJob.getTask());
						nextJob.setDelay(latelyJob.getDelay());
						nextJob.setStartTime(currentTime + latelyJob.getDelay());
						jobHeap.offer(nextJob);
					}
				}else{
					//等待给定时间(可中途唤醒)
					LockSupport.parkUntil(latelyJob.getStartTime());
				}
			}
		});
		{
			thread.start();
		}
		//唤醒调度线程
		//当有新任务加入或需要重新调度时调用
		void wakeUp(){
			LockSupport.unpark(thread);
		}
	}
	
	static public class MyJob {
		private Runnable task;//定时任务
		private long startTime;//启动时间
		private long delay;//时间间隔
		public long getDelay() {return delay;}
		public void setDelay(long delay) {this.delay = delay;}
		public long getStartTime() {return startTime;}
		public void setStartTime(long startTime) {this.startTime = startTime;}
		public Runnable getTask() {return task;}
		public void setTask(Runnable task) {this.task = task;}
	}
}