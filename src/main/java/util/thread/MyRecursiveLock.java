package util.thread;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
/**
 * 自定义递归锁
 */
public class MyRecursiveLock {
	//原子变量
	private final AtomicInteger state = new AtomicInteger(0);
	//储存持有锁的线程
	private volatile Thread owner = null;
	//原子化节点
	private final AtomicReference<Node> head = new AtomicReference<>(new Node());
	private final AtomicReference<Node> tail = new AtomicReference<>(head.get());

	void lock() {
		//已有锁,自增递归锁
		if (owner == Thread.currentThread()) {
			state.incrementAndGet();
			return;
		}
		//直接获得锁(不公平锁 有概率跳过队列) 注释后变为公平锁
		if (state.compareAndSet(0, 1)) {
			//记录持有锁的本线程
			owner = Thread.currentThread();
			return;
		}
		//创建新节点
		Node current = new Node();
		current.thread = Thread.currentThread();
		//不断CAS尝试链接尾节点
		while (true) {
			Node currentTail = tail.get();
			if (tail.compareAndSet(currentTail, current)) {
				current.prev = currentTail;
				currentTail.next = current;
				break;
			}
		}
		//休眠直到唤醒
		while (true) {
			//检查自己是否为头节点
			if (current.prev == head.get() && state.compareAndSet(0, 1)) {
				//替换头节点
				owner = Thread.currentThread();
				head.set(current);
				current.prev.next = null;
				current.prev = null;
				return;
			}
			//避免链接到尾节点后仅为当前节点后自锁
			LockSupport.park();
		}
	}

	void unlock() {
		//其他没有锁线程尝试解锁
		if (Thread.currentThread() != this.owner) {
			throw new IllegalStateException("not have lock,can't to unlock");
		}
		int i = state.get();
		if (i <= 0) {
			throw new RuntimeException("lock state <= 0");
		}
		i -= 1;
		state.set(i);
		if (i == 0){
			//先获取头节点
			Node headNode = head.get();
			Node next = headNode.next;
			if (next != null) {
				//唤醒下一个节点
				LockSupport.unpark(next.thread);
			}
		}
	}

	class Node {
		Node prev;//前节点
		Node next;//后节点
		Thread thread;//持有线程
	}
}
