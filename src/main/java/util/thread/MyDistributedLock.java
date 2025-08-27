package util.thread;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.params.SetParams;

import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
/**
 * 基于Redis分布式锁
 */
public class MyDistributedLock {
	private final JedisPool jedisPool;
	private final String lockKey;
	private final String lockValue;
	private final AtomicBoolean locked = new AtomicBoolean(false);
	private final AtomicBoolean renewalRunning = new AtomicBoolean(false);//锁的续期线程是否正在运行
	private Thread renewalThread;//锁的续期线程

	// Lua 脚本
	private static final String LOCK_SCRIPT =
			"if redis.call('setnx', KEYS[1], ARGV[1]) == 1 then " +
					"return redis.call('expire', KEYS[1], ARGV[2]) " +
					"else return 0 end";

	private static final String UNLOCK_SCRIPT =
			"if redis.call('get', KEYS[1]) == ARGV[1] then " +
					"return redis.call('del', KEYS[1]) " +
					"else return 0 end";
	/**
	 * 构造函数
	 * @param jedisPool JedisPool实例
	 * @param lockKey 锁的key
	 */
	public MyDistributedLock(JedisPool jedisPool, String lockKey) {
		this.jedisPool = jedisPool;
		this.lockKey = lockKey;
		this.lockValue = Thread.currentThread().getId() + "-" + System.currentTimeMillis();
	}

	/**
	 * 构造函数
	 * @param host Redis 服务器地址
	 * @param port Redis 端口
	 * @param lockKey 锁的key
	 */
	public MyDistributedLock(String host, int port, String lockKey) {
		this(new JedisPool(new JedisPoolConfig(), host, port), lockKey);
	}
	/**
	 * 尝试获取锁，最多等待waitTime时间
	 * @param waitTime 最长等待时间
	 * @param unit 时间单位
	 * @return 是否获取成功
	 * @throws InterruptedException 线程被中断
	 */
	public boolean tryLock(long waitTime, TimeUnit unit) throws InterruptedException {
		long waitMillis = unit.toMillis(waitTime);
		long startTime = System.currentTimeMillis();
		//有限定时间的 自旋获取锁
		while (System.currentTimeMillis() - startTime < waitMillis) {
			if (acquireLock()) {
				return true;
			}
			LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
			if (Thread.currentThread().isInterrupted()) {
				throw new InterruptedException("获取锁被中断");
			}
		}
		return false;
	}
	/**
	 * 获取锁
	 * @throws InterruptedException 线程被中断
	 */
	public void lock() throws InterruptedException {
		//无限等待 自旋获取锁
		while (!acquireLock()) {
			LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
			if (Thread.currentThread().isInterrupted()) {
				throw new InterruptedException("获取锁被中断");
			}
		}
	}

	/**
	 * CAS去尝试获取锁
	 * @return 是否获取成功
	 */
	private boolean acquireLock() {
		try (Jedis jedis = jedisPool.getResource()) {
			//使用SET命令的NX和EX选项
			//NX 仅在密钥不存在时设置密钥（CAS）
			//EX 设置指定的过期时间，以秒为单位
			String result = jedis.set(lockKey, lockValue,
					SetParams.setParams().nx().ex(30));
			if ("OK".equals(result)) {
				locked.set(true);
				//启动锁的续期线程
				startRenewalThread();
				return true;
			}
			return false;
		} catch (Exception e) {
			return false;
		}
	}
	/**
	 * 启动锁的续期线程
	 */
	private void startRenewalThread() {
		//确保只有一个线程在运行
		if (renewalRunning.compareAndSet(false, true)) {
			renewalThread = new Thread(() -> {
				try (Jedis jedis = jedisPool.getResource()) {
					while (locked.get() && !Thread.currentThread().isInterrupted()) {
						try {
							//续期
							if (isLockOwnedByMe(jedis)) {
								jedis.expire(lockKey, 30);
							}
							//锁被其他线程占用
							else {
								locked.set(false);
								break;
							}
							TimeUnit.SECONDS.sleep(20);
						} catch (InterruptedException e) {
							Thread.currentThread().interrupt();
							break;
						} catch (Exception e) {
							break;
						}
					}
				} finally {
					renewalRunning.set(false);
				}
			}, "Lock-Renewal-" + lockKey);
			//设置为守护线程
			renewalThread.setDaemon(true);
			renewalThread.start();
		}
	}

	/**
	 * 判断锁是否属于当前线程
	 * @param jedis Jedis实例
	 * @return 是否属于当前线程
	 */
	private boolean isLockOwnedByMe(Jedis jedis) {
		try {
			String currentValue = jedis.get(lockKey);
			return lockValue.equals(currentValue);
		} catch (Exception e) {
			return false;
		}
	}
	/**
	 * 释放锁
	 */
	public void unlock() {
		if (locked.compareAndSet(true, false)) {
			try (Jedis jedis = jedisPool.getResource()) {
				//使用Lua脚本保证原子性
				Object result = jedis.eval(UNLOCK_SCRIPT,
						Collections.singletonList(lockKey),
						Collections.singletonList(lockValue));
				//结果大于0表示删除成功
				if (result instanceof Long && (Long) result > 0) {
					// 锁成功释放
				}
			} catch (Exception e) {
				//处理异常
			} finally {
				//中断续期线程
				if (renewalThread != null) {
					renewalThread.interrupt();
				}
			}
		}
	}
	/**
	 * 判断锁是否被当前线程占用
	 * @return 是否被当前线程占用
	 */
	public boolean isLocked() {
		try (Jedis jedis = jedisPool.getResource()) {
			return locked.get() && isLockOwnedByMe(jedis);
		} catch (Exception e) {
			return false;
		}
	}
	/**
	 * 尝试获取锁
	 * @return 是否获取成功
	 */
	public boolean tryLock() {
		return acquireLock();
	}
	/**
	 * 销毁锁
	 */
	public void destroy() {
		unlock();
		if (renewalThread != null && renewalThread.isAlive()) {
			renewalThread.interrupt();
		}
		jedisPool.close(); // 关闭连接池
	}
}


