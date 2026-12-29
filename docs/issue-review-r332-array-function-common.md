# R332 · 数组拼接与元素类型

早期版本直接按接收数组的类型处理参数。这样会把需要更宽类型的元素按较窄类型转换，也会让客户端在执行前看到错误的类型编号。

`22718930` 修正了 `array_cat`、`array_append` 和 `array_prepend`。它们先确定共同的元素类型，再按该类型转换输入。下面两条查询的结果都是 `bigint[]`。

~~~sql
SELECT array_append(ARRAY[1, 2], 3000000000::bigint);
SELECT array_cat(ARRAY[1, 2], ARRAY[3000000000::bigint]);
~~~

[617 项 C++ 检查](../tests/array_function_common_test.cpp)和 [1,265 项协议检查](../tests/array_function_common_protocol_e2e_test.py)已通过。协议测试使用 [PostgreSQL 18.6 的预期结果](../tests/compat/array_function_common_pg18_expected.json)，检查值、空值、类型编号以及错误发生在哪一步。查询只请求列描述时，不应提前执行带副作用的参数。

这里的验证范围是三个数组函数。数组列写入时的长度限制另见[数组列测试](issue-review-r334-array-column-input.md)。
