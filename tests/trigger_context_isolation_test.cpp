#include "commands/TableManage.h"
#include "parser/query_binding.h"

#include <cassert>
#include <future>
#include <iostream>
#include <thread>

using namespace dbms;

int main() {
    StorageEngine engine;
    auto firstTransition = std::make_shared<TriggerTransitionRelation>();
    auto secondTransition = std::make_shared<TriggerTransitionRelation>();
    std::promise<void> firstReady, secondReady, firstCleared;
    auto firstReadyResult = firstReady.get_future();
    auto secondReadyResult = secondReady.get_future();
    auto firstClearedResult = firstCleared.get_future();

    std::thread first([&] {
        StorageEngine::TriggerCtx context;
        context.vars.emplace("tg_name", "first_backend");
        context.namedTransitionRows.emplace("changed", firstTransition);
        engine.setExecFunctionCtx(std::move(context));
        firstReady.set_value();
        secondReadyResult.wait();

        auto& pending = engine.getExecFunctionCtxMut();
        assert(pending.vars.at("tg_name") == "first_backend");
        assert(pending.namedTransitionRows.at("changed") == firstTransition);
        engine.clearExecFunctionCtx();
        firstCleared.set_value();
    });
    std::thread second([&] {
        firstReadyResult.wait();
        StorageEngine::TriggerCtx context;
        context.vars.emplace("tg_name", "second_backend");
        context.namedTransitionRows.emplace("changed", secondTransition);
        engine.setExecFunctionCtx(std::move(context));
        secondReady.set_value();
        firstClearedResult.wait();

        const auto& pending = engine.getExecFunctionCtx();
        assert(pending.vars.at("tg_name") == "second_backend");
        assert(pending.namedTransitionRows.at("changed") == secondTransition);
        engine.clearExecFunctionCtx();
    });
    first.join();
    second.join();
    assert(engine.getExecFunctionCtx().empty());
    std::cout << "Trigger diagnostics and transition aliases stay with their backend\n";
}
