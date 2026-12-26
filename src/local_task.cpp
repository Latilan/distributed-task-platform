#include "child_process.hpp"

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string_view>

int main(int argc, char** argv) {
    if (argc < 2 || std::string_view(argv[1]) == "--help") {
        std::cerr << "usage: local_task <executable-path> [args...]\n"
                     "example: ./build/local_task /usr/bin/wc -l src/worker.cpp\n";
        return argc < 2 ? 2 : 0;
    }

    try {
        using namespace std::chrono;
        const auto start = steady_clock::now();
        platform::ChildProcess child({argv + 1, argv + argc});

        // 先持续读日志。先等待退出会让输出量大的任务卡在写满的管道上。
        while (!child.eof()) {
            std::cout << child.read_chunk() << std::flush;
            if (!std::cout) throw std::runtime_error("cannot write task output");
        }

        // 管道关闭后任务仍可能在运行，等 waitpid 返回才能确定最终结果。
        const int code = child.exit_code().value();
        const auto elapsed = duration_cast<milliseconds>(steady_clock::now() - start);
        std::cerr << "[local_task] " << (code == 0 ? "SUCCESS" : "FAILED")
                  << " exit=" << code << " elapsed_ms=" << elapsed.count() << '\n';
        return code;
    } catch (const std::exception& error) {
        std::cerr << "[local_task] " << error.what() << '\n';
        return 125;
    }
}
