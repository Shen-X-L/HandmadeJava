package util.thread;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
/**
 * 自定义锁
 */
public class MyLock {
	//原子变量
	private final AtomicBoolean flag = new AtomicBoolean(false);
	//储存持有锁的线程
	private volatile Thread owner =null;
	//原子化节点
	//在使用相同的锁对象时使用相同的链表节点
	private final AtomicReference<Node> head = new AtomicReference<>(new Node());
	private final AtomicReference<Node> tail = new AtomicReference<>(head.get());

	void lock(){
		//直接获得锁(不公平锁 有概率跳过队列) 注释后变为公平锁
		if(flag.compareAndSet(false,true)){
			owner = Thread.currentThread();
			return;
		}

		//创建新节点
		Node current = new Node();
		current.thread = Thread.currentThread();
		//不断CAS尝试链接尾节点
		while(true){
			Node currentTail = tail.get();
			if(tail.compareAndSet(currentTail,current)){
				current.prev = currentTail;
				currentTail.next = current;
				break;
			}
		}
		//休眠直到唤醒
		while(true){
			//LockSupport.park()后置 优先检查是否为头节点下一位 避免链接到尾节点后仅为当前节点后自锁
			//检查自己的上一位是否为头节点 && 尝试获取锁
			if(current.prev == head.get() && flag.compareAndSet(false,true)){
				//替换头节点并断连上一位
				owner = Thread.currentThread();
				head.set(current);
				current.prev.next = null;
				current.prev = null;
				return;
			}
			//等待唤醒
			LockSupport.park();
		}
	}
	void unlock(){
		//其他没有锁线程尝试解锁
		if(Thread.currentThread()!=this.owner){
			throw new IllegalStateException("not have lock,can't to unlock");
		}
		//先获取头节点
		Node headNode = head.get();
		Node next = headNode.next;
		//解锁
		flag.set(false);
		if(next != null){
			//唤醒下一个节点
			LockSupport.unpark(next.thread);
		}
	}
	static class Node{
		public Node prev;//前节点
		public Node next;//后节点
		public Thread thread;//持有线程
	}
}

