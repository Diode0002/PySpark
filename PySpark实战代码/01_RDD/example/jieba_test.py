import jieba
if __name__ == "__main__":
    content="小明硕士毕业于一个大学，然后打工了"
    result=jieba.cut(content,True)
    print(list(result))
    print(type(result))

    result2=jieba.cut(content,False)
    print(list(result2))

    #用于搜索引擎模式，等同于允许二次组合的场景
    result3=jieba.cut_for_search(content)
    print(",".join(result3))