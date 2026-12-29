// Concurrent reloads publish complete values, even with long archive paths.
#include "Config.h"
#include "commands/TableManage.h"
#include "executor/ExecutionPlan.h"
#include <atomic>
#include <cassert>
#include <iostream>
#include <thread>
#include <vector>

extern dbms::Config g_config;
extern dbms::StorageEngine g_engine;

int main() {
    using namespace dbms;
    Config a, b;
    a.archiveCommand = std::string(512, 'a');
    b.archiveCommand = std::string(1024, 'b');
    a.workMemKb = 128;
    b.workMemKb = 8192;
    QueryPlanner::CostModel low, high;
    low.seqPageCost = 1;
    low.randomPageCost = 4;
    high.seqPageCost = 2;
    high.randomPageCost = 8;

    g_config.publish(a);
    QueryPlanner::setCostModel(low);
    g_engine.setBackgroundIntervals(5, 600000);
    std::atomic<unsigned> ready{0};
    const auto start = [&] {
        ++ready;
        while (ready < 4) std::this_thread::yield();
    };
    std::vector<std::thread> readers;
    for (int i = 0; i < 3; ++i) readers.emplace_back([&] {
        start();
        for (int n = 0; n < 4000; ++n) {
            const auto cfg = g_config.snapshot();
            assert((cfg.workMemKb == a.workMemKb && cfg.archiveCommand == a.archiveCommand) ||
                   (cfg.workMemKb == b.workMemKb && cfg.archiveCommand == b.archiveCommand));
            const auto archive = g_config.read(&Config::archiveCommand);
            assert(archive == a.archiveCommand || archive == b.archiveCommand);
            const auto cost = QueryPlanner::costModel();
            assert(cost.randomPageCost == cost.seqPageCost * 4);
            const auto price = QueryPlanner::costScan("seq_scan", 0, 3);
            assert(price == 3 || price == 6);
            const auto workers = QueryPlanner::parallelWorkers();
            assert(workers == 0 || workers == 3);
        }
    });
    start();
    for (int n = 0; n < 4000; ++n) {
        g_config.publish(n % 2 ? a : b);
        QueryPlanner::setCostModel(n % 2 ? low : high);
        QueryPlanner::setParallelWorkers(n % 2 ? 0 : 3);
        if (n % 64 == 0) g_engine.wakeBackgroundWorker();
    }
    for (auto& reader : readers) reader.join();
    g_config.publish(Config{});
    std::cout << "[CONFIG] concurrent publication, archiver and planning passed\n";
}
