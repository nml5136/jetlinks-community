// @ts-ignore
import {java} from "java";
// @ts-ignore
import {reactor} from "reactor";
// @ts-ignore
import {} from "engine-utils";


declare var handler: RuleDataHandler;
declare var context: ExecutionContext;

declare class RuleData {

    /**
     * 规则数据ID
     */
    getId(): string;

    /**
     * 规则上下文ID
     */
    getContextId(): string;

    /**
     * 上游节点输入的数据
     */
    getData(): object;

}

declare class MessageContext {

    /**
     *  上游节点输入的数据
     */
    data: object;

    /**
     * 上下文ID
     */
    contextId: string;

    /**
     * 规则数据ID
     */
    id: string;

    /**
     * 原始规则数据
     */
    original: RuleData;

    /**
     * 规则数据ID
     */
    getId(): string;

    /**
     * 规则上下文ID
     */
    getContextId(): string;

    /**
     * 上游节点输入的数据
     */
    getData(): object;

    /**
     * 获取上游节点原始数据
     */
    getOriginal(): RuleData;

    /**
     * 获取规则数据头信息
     * @param key
     */
    getHeader(key: string): java.util.Optional<object>;

    /**
     * 注册响应式异步任务
     * @param job 异步任务
     */
    async(job: reactor.core.publisher.Publisher<any>): MessageContext;

}

declare interface ExecutionContext {

    /**
     * 获取当前节点的作用域
     */
    node(): PersistenceScope;

    /**
     * 获取当前流程的作用域
     */
    flow(): PersistenceScope;

    /**
     * 获取指定节点的作用域
     * @param id 节点ID
     */
    node(id: string): PersistenceScope;

    /**
     * 获取指定ID的作用域
     * @param id ID
     */
    scope(id: string): PersistenceScope;

    /**
     * 根据规则数据获取作用域
     * @param data 规则数据
     */
    scope(data: RuleData): PersistenceScope;
}

declare interface PersistenceScope {

    /**
     * 设置数据
     *
     * @param key   key
     * @param value value
     * @return void
     */
    put(key: String, value: object): reactor.core.publisher.Mono<void>;

    /**
     * 设置多个数据
     *
     * @param keyValue keyValue
     * @return void
     */
    putAll(keyValue: java.util.Map<String, Object>): reactor.core.publisher.Mono<void>;

    /**
     * 获取指定key的数据,如果没有指定key则返回全部数据
     *
     * @param key key array
     * @return value
     */
    all(key: object[]): reactor.core.publisher.Mono<java.util.Map<String, Object>>;

    /**
     * 获取值
     *
     * @param key key
     * @return void
     */
    get(key: string): reactor.core.publisher.Mono<object>;

    /**
     * 获取配置然后删除
     *
     * @param key Key
     * @return 值
     */
    getAndRemove(key: string): reactor.core.publisher.Mono<object>;

    /**
     * 删除值
     *
     * @param key key
     * @return 被删除的值
     */
    remove(key: string): reactor.core.publisher.Mono<object>;

    /**
     * 清空作用域数据,不会清空Counter
     *
     * @return void
     */
    clear(): reactor.core.publisher.Mono<void>;

    /**
     * 获取一个计数器
     *
     * @param key key
     * @return 计数器
     */
    counter(key: string): ScopeCounter;

    /**
     * 获取默认计数器
     *
     * @return 计数器
     */
    counter(): ScopeCounter;
}

declare interface ScopeCounter {

    /**
     * 递增 1
     *
     * @return 自增后的值
     */
    inc(): reactor.core.publisher.Mono<java.lang.Double>;

    /**
     * 递减 1
     *
     * @return 递减后等值
     */
    dec(): reactor.core.publisher.Mono<java.lang.Double>;

    /**
     * 递增 n
     *
     * @return 自增后的值
     */
    inc(n: number): reactor.core.publisher.Mono<java.lang.Double>;

    /**
     * 递减 n
     *
     * @return 递减后等值
     */
    dec(n: number): reactor.core.publisher.Mono<java.lang.Double>;

    /**
     * 获取当前值
     *
     * @return 当前值
     */
    get(): reactor.core.publisher.Mono<java.lang.Double>;

    /**
     * 设置值
     *
     * @param value 新的值
     * @return 旧的值
     */
    set(value: number): reactor.core.publisher.Mono<void>;

    /**
     * 设置值并返回最新的值
     *
     * @param value 值
     * @return 最新的值
     */
    setAndGet(value: number): reactor.core.publisher.Mono<java.lang.Double>;

    /**
     * 获取值然后更新
     *
     * @param value 值
     * @return 更新前的值
     */
    getAndSet(value: number): reactor.core.publisher.Mono<java.lang.Double>;

    /**
     * 删除计数器
     */
    remove(): reactor.core.publisher.Mono<void>;
}

declare interface RuleDataHandler {


    /**
     * 监听消息,当上游节点输出数据时,将触发回调函数.
     *
     * 回调函数返回的结果将作为下游节点的输入数据.
     *
     * @param callback 回调函数
     */
    onMessage(callback: (rule: MessageContext) => object | Array<object>): RuleDataHandler

    /**
     * 标记函数存在阻塞操作
     */
    blocking(): RuleDataHandler;
}
