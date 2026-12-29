#pragma once

#include <new>

// Include once in a test executable that replaces throwing new/delete.
// Standard library algorithms such as stable_sort can allocate with
// nothrow new and use ordinary sized delete. Forward both entry points to
// the test allocator so accounting, fault injection and deallocation agree
// even when a sanitizer supplies its own global nothrow overloads.
void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    try { return ::operator new(size); } catch (...) { return nullptr; }
}
void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    try { return ::operator new[](size); } catch (...) { return nullptr; }
}
void* operator new(std::size_t size, std::align_val_t align, const std::nothrow_t&) noexcept {
    try { return ::operator new(size, align); } catch (...) { return nullptr; }
}
void* operator new[](std::size_t size, std::align_val_t align, const std::nothrow_t&) noexcept {
    try { return ::operator new[](size, align); } catch (...) { return nullptr; }
}
void operator delete(void* p, const std::nothrow_t&) noexcept {
    ::operator delete(p);
}
void operator delete[](void* p, const std::nothrow_t&) noexcept {
    ::operator delete[](p);
}
void operator delete(void* p, std::align_val_t align, const std::nothrow_t&) noexcept {
    ::operator delete(p, align);
}
void operator delete[](void* p, std::align_val_t align, const std::nothrow_t&) noexcept {
    ::operator delete[](p, align);
}
