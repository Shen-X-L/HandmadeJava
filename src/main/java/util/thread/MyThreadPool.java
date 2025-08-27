package util.thread;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
/**
 * 自定义线程池
 */
public class MyThreadPool {

	//线程池任务数
	private final BlockingQueue<Runnable> blockingQueue = new ArrayBlockingQueue<>(1024);

	//核心任务数 辅助任务数 核心线程 辅助线程
	private int corePoolSize = 10;
	private int maxSize = 16;
	private final List<Thread> coreList = new ArrayList<>();
	private final List<Thread> supportList = new ArrayList<>();

	//超时控制
	private long timeout = 1;
	private TimeUnit timeUnit = TimeUnit.SECONDS;

	//停止标志
	private volatile boolean stop;

	//锁对象
	private final Object coreLock = new Object();
	private final Object supportLock = new Object();

	public MyThreadPool(int corePoolSize, int maxSize, long timeout, TimeUnit timeUnit) {
		this.corePoolSize = corePoolSize;
		this.maxSize = maxSize;
		this.timeout = timeout;
		this.timeUnit = timeUnit;
	}
	//核心线程
	class CoreThread extends Thread {
		@Override
		public void run() {
			try {
				//检查 停止标准 && 当前线程是否被设置了中断标志
				while (!stop && !Thread.currentThread().isInterrupted()) {
					//阻塞获取元素 直到有元素可用或被中断
					Runnable command = blockingQueue.take();
					command.run();
				}
			} catch (InterruptedException e) {
				//设置当前线程的中断标志
				Thread.currentThread().interrupt();
			} finally {
				//操作数组移除时加锁
				synchronized (coreLock) {coreList.remove(this);}
				System.out.println(Thread.currentThread().getName() + "线程执行完毕");
			}
		}
	}
	//辅助线程
	class SupportThread extends Thread{
		@Override
		public void run(){
			try {
				while(!stop && !Thread.currentThread().isInterrupted()){
					//带超时的阻塞获取元素
					Runnable command = blockingQueue.poll(timeout, timeUnit);
					//超时未取到任务结束
					if(command == null){break;}
					command.run();
				}
			} catch (InterruptedException e) {
				throw new RuntimeException(e);
			} finally {
				//操作数组移除时加锁
				synchronized (supportLock) {supportList.remove(this);}
				System.out.println(Thread.currentThread().getName() + "线程执行完毕");
			}
		}
	}
	//拒绝策略接口
	public interface RejectedExecutionHandler {
		void rejectedExecution(Runnable task, MyThreadPool pool);
	}
	//默认实现:抛出异常
	private RejectedExecutionHandler handler = (task, pool) -> {
		throw new RuntimeException("阻塞队列已满，拒绝任务");
	};
	//设置拒绝策略
	public void setRejectedExecutionHandler(RejectedExecutionHandler handler) {
		this.handler = handler;
	}
	//修改 execute()
	void execute(Runnable command) {
		if (command == null) {throw new NullPointerException("任务不能为 null");}
		//1. 直接尝试入队(无需加锁，BlockingQueue 线程安全)
		if (blockingQueue.offer(command)) {return;}
		//2. 队列已满，尝试创建新线程(需加锁保护 coreList/supportList)检查是否能创建核心线程
		synchronized (coreLock) {
			if (coreList.size() < corePoolSize) {
				Thread thread = new CoreThread();
				coreList.add(thread);
				thread.start();
			}
		}
		//3. 创建线程后重新尝试入队(可能成功)
		if (blockingQueue.offer(command)) {return;}
		//4. 检查是否能创建辅助线程
		synchronized (supportLock) {
			if (coreList.size() + supportList.size() < maxSize) {
				Thread thread = new SupportThread();
				supportList.add(thread);
				thread.start();
			}
		}
		//5. 创建线程后重新尝试入队(可能成功)
		if (blockingQueue.offer(command)) {return;}
		//6. 触发拒绝策略
		handler.rejectedExecution(command, this);
	}
	//关闭线程池
	public void shutdown() {
		stop = true;
		synchronized (supportLock) {
			//中断核心线程(使其从 take() 唤醒)
			for (Thread thread : coreList) {thread.interrupt();}
			//中断辅助线程
			for (Thread thread : supportList) {thread.interrupt();}
		}
	}
	//立即关闭(尝试中断所有线程，并清空队列)
	public List<Runnable> shutdownNow() {
		stop = true;
		List<Runnable> remainingTasks = new ArrayList<>();
		//清空队列并返回未执行的任务
		blockingQueue.drainTo(remainingTasks);
		synchronized (supportLock) {
			//发送中断信号 中断核心线程
			for (Thread thread : coreList) {thread.interrupt();}
			//发送中断信号 中断辅助线程
			for (Thread thread : supportList) {thread.interrupt();}
		}
		return remainingTasks;
	}


	public static void main(String[] args){
		MyThreadPool myThreadPool = new MyThreadPool(10,16,1,TimeUnit.SECONDS);
		for(int i = 0;i < 10;++i){
			myThreadPool.execute(()->{
				try{
					Thread.sleep(1000);
				}catch (InterruptedException e){
					throw new RuntimeException(e);
				}
				System.out.println(Thread.currentThread().getName());
			});
		}
		System.out.println("主线程运行结尾");
	}
}


