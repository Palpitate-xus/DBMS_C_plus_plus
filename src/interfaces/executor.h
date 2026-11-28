#pragma once

#include <chrono>
#include <cstdint>

#include <string>
#include <vector>

namespace dbms {

// ============================================================================
// 执行引擎接口 (Volcano Iterator Model)
// Concrete Volcano operators live in src/executor/ExecutionPlan.cpp and
// implement the lifecycle contract exposed here.
// ============================================================================

// 执行算子基类
class IOperator {
public:
    virtual ~IOperator() = default;

    // 初始化：分配资源、打开子算子；返回 true 表示成功
    virtual bool open() = 0;

    // 获取下一行；返回 true 表示有数据，false 表示流结束
    virtual bool next(std::string& out) = 0;

    // 错误状态与正常 EOF 分离。调用方必须在 next/open 返回 false 后
    // 检查该状态，不能把页面 I/O、锁冲突或策略求值失败当成空结果。
    virtual bool hasError() const { return false; }
    virtual std::string errorMessage() const { return {}; }

    // 关闭：释放资源
    virtual void close() = 0;

    // 估计行数
    virtual double estimatedRows() const { return 0; }

    // 估计成本
    virtual double estimatedCost() const { return 0; }

    // 子算子
    virtual std::vector<IOperator*> children() { return {}; }

    enum class Instrumentation { Disabled, Rows, Timed };

    static Instrumentation instrumentation() { return instrumentation_; }

    // The SQL executor selects a mode for the statement. Nested execution
    // inherits it unless another EXPLAIN ANALYZE temporarily requests one.
    class ScopedInstrumentation {
    public:
        explicit ScopedInstrumentation(Instrumentation mode)
            : previous_(instrumentation_) { instrumentation_ = mode; }
        ~ScopedInstrumentation() { instrumentation_ = previous_; }
        ScopedInstrumentation(const ScopedInstrumentation&) = delete;
        ScopedInstrumentation& operator=(const ScopedInstrumentation&) = delete;

    private:
        Instrumentation previous_;
    };

    // Loops count next() invocations, including any end-of-stream probe.
    double runtimeMs() const { return runtimeMs_; }
    uint64_t runtimeLoops() const { return runtimeLoops_; }
    uint64_t runtimeRows() const { return runtimeRows_; }
    void resetRuntimeStats() {
        runtimeMs_ = 0;
        runtimeLoops_ = 0;
        runtimeRows_ = 0;
    }

protected:
    // Startup work (materialization, sorting, OFFSET) is real execution.
    // It contributes time without inventing a next() call or emitted row.
    struct OpenInstrument {
        IOperator* self;
        std::chrono::steady_clock::time_point tick{};
        explicit OpenInstrument(IOperator* op)
            : self(instrumentation_ == Instrumentation::Timed ? op : nullptr) {
            if (self) tick = std::chrono::steady_clock::now();
        }
        ~OpenInstrument() {
            if (self) {
                self->runtimeMs_ += std::chrono::duration<double, std::milli>(
                    std::chrono::steady_clock::now() - tick).count();
            }
        }
    };

    // Capture the mode on entry so an operator can temporarily execute a
    // nested plan under another mode without changing its own accounting.
    struct NextInstrument {
        IOperator* self;
        Instrumentation mode;
        bool emitted = false;
        std::chrono::steady_clock::time_point tick{};
        explicit NextInstrument(IOperator* op) : self(op), mode(instrumentation_) {
            if (mode == Instrumentation::Timed) tick = std::chrono::steady_clock::now();
        }
        ~NextInstrument() {
            if (mode == Instrumentation::Disabled) return;
            if (mode == Instrumentation::Timed) {
                self->runtimeMs_ += std::chrono::duration<double, std::milli>(
                    std::chrono::steady_clock::now() - tick).count();
            }
            ++self->runtimeLoops_;
            if (emitted) ++self->runtimeRows_;
        }
    };

private:
    // Native plan consumers can still collect actuals by executing a plan
    // directly and rendering it afterwards.
    inline static thread_local Instrumentation instrumentation_ = Instrumentation::Timed;
    double runtimeMs_ = 0;
    uint64_t runtimeLoops_ = 0;
    uint64_t runtimeRows_ = 0;
};

} // namespace dbms
