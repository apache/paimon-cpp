/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/core/options/global_index_options.h"

#include <map>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/defs.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

TEST(GlobalIndexOptionsTest, IndexColumnsAndOptionKeyPrecedence) {
    std::map<std::string, std::string> options;
    ASSERT_EQ(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS,
              GlobalIndexOptions::IndexColumnsOptionKey(options, "full-text"));
    ASSERT_TRUE(GlobalIndexOptions::IndexColumns(options, "full-text").empty());

    options[Options::PK_FULL_TEXT_INDEX_COLUMNS] = " status ";
    ASSERT_EQ(Options::PK_FULL_TEXT_INDEX_COLUMNS,
              GlobalIndexOptions::IndexColumnsOptionKey(options, "full-text"));
    ASSERT_EQ(std::vector<std::string>({"status"}),
              GlobalIndexOptions::IndexColumns(options, "full-text"));

    options[Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMN] = "title";
    ASSERT_EQ(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMN,
              GlobalIndexOptions::IndexColumnsOptionKey(options, "full-text"));
    ASSERT_EQ(std::vector<std::string>({"title"}),
              GlobalIndexOptions::IndexColumns(options, "full-text"));

    options[Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS] = " status , title ";
    ASSERT_EQ(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS,
              GlobalIndexOptions::IndexColumnsOptionKey(options, "full-text"));
    ASSERT_EQ(std::vector<std::string>({"status", "title"}),
              GlobalIndexOptions::IndexColumns(options, "full-text"));

    options[Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS] = "";
    ASSERT_EQ(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS,
              GlobalIndexOptions::IndexColumnsOptionKey(options, "full-text"));
    ASSERT_EQ(std::vector<std::string>({""}),
              GlobalIndexOptions::IndexColumns(options, "full-text"));

    options[Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS] = ",";
    ASSERT_EQ(std::vector<std::string>({"", ""}),
              GlobalIndexOptions::IndexColumns(options, "full-text"));

    std::map<std::string, std::string> btree_options = {
        {"global-index.btree.index-column", "price"}};
    ASSERT_EQ("global-index.btree.index-column",
              GlobalIndexOptions::IndexColumnsOptionKey(btree_options, "btree"));
    ASSERT_EQ(std::vector<std::string>({"price"}),
              GlobalIndexOptions::IndexColumns(btree_options, "btree"));
}

TEST(GlobalIndexOptionsTest, ParseIndexOptionsSharedAndLegacyEncoding) {
    using ParsedOptionMap = LinkedHashMap<std::string, std::string>;
    using EntryList = std::vector<std::pair<std::string, std::string>>;
    ASSERT_OK_AND_ASSIGN(
        ParsedOptionMap shared_full_text,
        GlobalIndexOptions::ParseIndexOptions(
            R"({"tokenizer":"standard","tokenizer":"jieba","threshold":0.0001,"big":123456789012345678901,"stop-words":["a",{"k":1},[2],null,0.0001,"b"],"custom":{"m":"x","m":"y"},"nul":"a\u0000b"})",
            "fields.content.index-options", "full-text"));
    ASSERT_EQ((EntryList{{"tokenizer", "jieba"},
                         {"threshold", "1.0E-4"},
                         {"big", "123456789012345678901"},
                         {"stop-words", "a;;;null;1.0E-4;b"},
                         {"custom", R"({"m":"y"})"},
                         {"nul", std::string("a\0b", 3)}}),
              EntryList(shared_full_text.begin(), shared_full_text.end()));

    ASSERT_OK_AND_ASSIGN(ParsedOptionMap legacy_full_text,
                         GlobalIndexOptions::ParseIndexOptions(
                             R"({"stop-words":["a","b"],"custom":{"k":1},"neg-zero":-0})",
                             "fields.content.pk-full-text.index.options", "full-text"));
    ASSERT_EQ(
        (EntryList{{"stop-words", R"(["a","b"])"}, {"custom", R"({"k":1})"}, {"neg-zero", "0"}}),
        EntryList(legacy_full_text.begin(), legacy_full_text.end()));

    ASSERT_OK_AND_ASSIGN(
        ParsedOptionMap shared_non_full_text,
        GlobalIndexOptions::ParseIndexOptions(R"({"tags":["a","b"],"block-size":"64 kb"})",
                                              "fields.price.index-options", "btree"));
    ASSERT_EQ((EntryList{{"tags", R"(["a","b"])"}, {"block-size", "64 kb"}}),
              EntryList(shared_non_full_text.begin(), shared_non_full_text.end()));

    for (const std::string& bad_json :
         {std::string("[]"), std::string("not-json"), std::string(R"("scalar")"),
          std::string("123"), std::string(R"({"tokenizer":)"),
          std::string(R"({"tokenizer":"jieba"})") + std::string("\0tail", 5)}) {
        ASSERT_NOK_WITH_MSG(
            GlobalIndexOptions::ParseIndexOptions(bad_json, "fields.content.index-options",
                                                  "full-text"),
            "fields.content.index-options must be a JSON object of option key-value pairs.");
    }
    for (const std::string& option_key :
         {std::string("fields.content.index-options"),
          std::string("fields.content.pk-full-text.index.options")}) {
        ASSERT_NOK_WITH_MSG(
            GlobalIndexOptions::ParseIndexOptions(R"({"tokenizer":null})", option_key, "full-text"),
            option_key + " value for key tokenizer must not be null.");
    }
}

TEST(GlobalIndexOptionsTest, ResolveIndexOptionsAcrossIndexTypes) {
    using OptionMap = std::map<std::string, std::string>;
    ASSERT_OK_AND_ASSIGN(OptionMap empty_type, GlobalIndexOptions::ResolveIndexOptions(
                                                   {{"bucket", "1"}}, /*type=*/"", "content"));
    ASSERT_EQ((OptionMap{{"bucket", "1"}}), empty_type);

    ASSERT_OK_AND_ASSIGN(
        OptionMap btree_resolved,
        GlobalIndexOptions::ResolveIndexOptions(
            {{"btree-index.block-size", "128 kb"},
             {"fields.price.index-options",
              R"({"block-size":"64 kb","sorted-index.records-per-file":1000,"fields.other.k":"v"})"}},
            "btree", "price"));
    ASSERT_EQ("64 kb", btree_resolved.at("btree-index.block-size"));
    ASSERT_EQ("1000", btree_resolved.at("sorted-index.records-per-file"));
    ASSERT_EQ("v", btree_resolved.at("fields.other.k"));

    ASSERT_OK_AND_ASSIGN(OptionMap legacy_btree_resolved,
                         GlobalIndexOptions::ResolveIndexOptions(
                             {{"btree-index.block-size", "64 kb"},
                              {"fields.price.pk-btree.index.options",
                               R"({"block-size":"64 kb","sorted-index.records-per-file":1000})"}},
                             "btree", "price"));
    ASSERT_EQ("64 kb", legacy_btree_resolved.at("btree-index.block-size"));
    ASSERT_EQ("1000", legacy_btree_resolved.at("btree-index.sorted-index.records-per-file"));
    ASSERT_EQ(0, legacy_btree_resolved.count("sorted-index.records-per-file"));

    ASSERT_OK_AND_ASSIGN(OptionMap blank_shared_masks_legacy,
                         GlobalIndexOptions::ResolveIndexOptions(
                             {{"bitmap-index.version", "1"},
                              {"fields.status.pk-bitmap.index.options", "invalid legacy json"},
                              {"fields.status.index-options", "   "}},
                             "bitmap", "status"));
    ASSERT_EQ("1", blank_shared_masks_legacy.at("bitmap-index.version"));

    ASSERT_OK_AND_ASSIGN(
        OptionMap vector_resolved,
        GlobalIndexOptions::ResolveIndexOptions(
            {{"ivf-flat.metric", "l2"},
             {"fields.emb.pk-vector.index.options", "invalid legacy json"},
             {"fields.emb.index-options", R"({"metric":"cosine","ivf-flat.nlist":64})"}},
            "ivf-flat", "emb"));
    ASSERT_EQ("cosine", vector_resolved.at("ivf-flat.metric"));
    ASSERT_EQ("cosine", vector_resolved.at("fields.emb.metric"));
    ASSERT_EQ("64", vector_resolved.at("ivf-flat.nlist"));
    ASSERT_EQ("64", vector_resolved.at("fields.emb.nlist"));

    ASSERT_NOK_WITH_MSG(
        GlobalIndexOptions::ResolveIndexOptions(
            {{"ivf-flat.metric", "l2"},
             {"fields.emb.pk-vector.index.options", R"({"metric":"cosine"})"}},
            "ivf-flat", "emb"),
        "fields.emb.pk-vector.index.options defines conflicting values for ivf-flat.metric.");
    ASSERT_NOK_WITH_MSG(
        GlobalIndexOptions::ResolveIndexOptions({{"fields.content.index-options", R"({"  ":"v"})"}},
                                                "full-text", "content"),
        "fields.content.index-options contains an empty option key.");
}

TEST(GlobalIndexOptionsTest, FullTextIndexOptionsFiltersToFullTextPrefix) {
    using OptionMap = std::map<std::string, std::string>;
    ASSERT_OK_AND_ASSIGN(
        OptionMap resolved,
        GlobalIndexOptions::FullTextIndexOptions(
            {{"bucket", "1"},
             {"full-text.tokenizer", "default"},
             {"fields.content.index-options",
              R"({"tokenizer":"jieba","lower-case":false,"stop-words":["paimon","lake"],"sorted-index.records-per-file":1000,"fields.other.x":"y"})"}},
            "content"));
    ASSERT_EQ((OptionMap{{"full-text.lower-case", "false"},
                         {"full-text.stop-words", "paimon;lake"},
                         {"full-text.tokenizer", "jieba"}}),
              resolved);
}

}  // namespace paimon::test
