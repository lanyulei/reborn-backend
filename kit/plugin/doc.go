// Package plugin 是本机插件运行库的插件侧与协议：插件代码跑在独立的子进程里，宿主只经本机 unix socket 调用。
// 只依赖标准库；不提供远程调用。宿主侧（进程管理、准入、隔离、热替换）在子包 kit/plugin/host——
// 插件二进制只 import 本包，不会把宿主代码编进去。
//
// # 模型
//
// 进程的单位是「插件包」：一个可执行文件，用 Serve 注册一个或多个具名插件。
// 同一个包里的插件共用一个进程——上百个插件按来源或用途打成若干个包，进程数与插件数无关。
// 包与包之间、包与宿主之间由进程边界隔离；同一个包内的插件同生共死，互不隔离。
//
// # 插件侧（Serve）
//
// 插件的 main 函数调用 Serve 并阻塞。处理函数 panic 只让那一次调用失败。宿主退出（标准输入关闭）
// 或收到 SIGTERM 时，处理完在途请求后退出。WithMeta 给插件附上自描述（宿主在握手时核对），
// 以 MetaFlag 为唯一参数执行插件程序时只打印自描述。
//
// # 本包导出的协议元素
//
//   - 调用结果：处理函数返回 *Error 表示业务错误（Code 由插件与调用方约定；CodeNotFound / CodeTooLarge /
//     CodePanic / CodeInternal 是插件侧产生的），其余错误被包成 CodeInternal。
//   - 宿主侧的调用错误哨兵 ErrNotFound / ErrUnavailable / ErrTimeout / ErrTooLarge / ErrDisabled / ErrClosed：
//     调用插件的一方用 errors.Is 判断，不必依赖 host 包。
//   - WithSecrets / Secrets：调用方把本次调用里的凭据声明为敏感值，宿主在插件输出进日志之前与错误信息里脱敏。
//   - SignedMessage：发布工具与宿主对「签名覆盖什么」的共同约定。
//   - Handshake：宿主交给 Spec.Verify 核对的握手内容。
//
// # 使用约束
//
//   - 进程崩溃时在途调用可能已经执行了一部分：插件操作必须幂等，或由调用方保证可重入。
//   - 插件与宿主同一系统用户运行：它读不到宿主的环境变量，但文件系统与网络的访问权限与宿主相同。
//   - 插件不要打印请求内容：标准输出 / 标准错误会进宿主日志，而凭据就在每次调用的请求里。
//   - 只支持类 Unix 系统；生产只支持 Linux。
package plugin
