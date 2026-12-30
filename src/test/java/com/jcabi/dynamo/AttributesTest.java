/*
 * SPDX-FileCopyrightText: Copyright (c) 2012-2026 Yegor Bugayenko
 * SPDX-License-Identifier: MIT
 */
package com.jcabi.dynamo;

import com.jcabi.immutable.ArrayMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ExpectedAttributeValue;

/**
 * Test case for {@link Attributes}.
 *
 * @since 0.1
 */
final class AttributesTest {

    @Test
    void worksAsMapWithCorrectKeySetSize() {
        MatcherAssert.assertThat(
            "should has size 1",
            new Attributes().with(
                "id",
                AttributeValue.builder().s("some text value").build()
            ).keySet(),
            Matchers.hasSize(1)
        );
    }

    @Test
    void worksAsMapWithCorrectEntry() {
        final String attr = "id";
        final AttributeValue value = AttributeValue.builder().s("some text value").build();
        MatcherAssert.assertThat(
            "should has some entry",
            new Attributes().with(attr, value),
            Matchers.hasEntry(attr, value)
        );
    }

    @Test
    void worksAsMapFromExistingMap() {
        final String attr = "id";
        final AttributeValue value = AttributeValue.builder().s("some text value").build();
        MatcherAssert.assertThat(
            "should has some text value",
            new Attributes(new Attributes().with(attr, value)),
            Matchers.hasEntry(attr, value)
        );
    }

    @Test
    void buildsExpectedKeys() {
        final String attr = "attr-13";
        final String value = "some value €";
        MatcherAssert.assertThat(
            "should has 'some value €'",
            new Attributes().with(attr, value).asKeys(),
            Matchers.hasEntry(
                attr,
                ExpectedAttributeValue.builder().value(
                    AttributeValue.builder().s(value).build()
                ).build()
            )
        );
    }

    @Test
    void filtersOutUnnecessaryKeys() {
        MatcherAssert.assertThat(
            "should be empty match",
            new Attributes()
                .with("first", "test-1")
                .with("second", "test-2")
                .only(Collections.singletonList("never"))
                .keySet(),
            Matchers.empty()
        );
    }

    @Test
    void caseSensitiveWithDifferentCase() {
        MatcherAssert.assertThat(
            "should has size 2",
            new Attributes().with(
                new ArrayMap<String, AttributeValue>()
                    .with("Gamma", AttributeValue.builder().s("").build())
                    .with("gAMma", AttributeValue.builder().s("").build())
            ).keySet(),
            Matchers.hasSize(2)
        );
    }

    @Test
    void caseSensitivePreservesKeys() {
        final String first = "Alpha";
        final String second = "AlPha";
        MatcherAssert.assertThat(
            "should has keys 'Alpha', 'AlPha'",
            new Attributes()
                .with(first, "val-1")
                .with(second, "val-2"),
            Matchers.allOf(
                Matchers.hasKey(first),
                Matchers.hasKey(second)
            )
        );
    }

    @Test
    void caseSensitiveFiltersCorrectly() {
        final String third = "Beta";
        MatcherAssert.assertThat(
            "should has key 'Beta'",
            new Attributes()
                .with(third, "some text to use")
                .only(Collections.singletonList(third)),
            Matchers.hasKey(third)
        );
    }

    @Test
    void buildsWithLongValue() {
        final String attr = UUID.randomUUID().toString();
        final long number = new Random().nextLong();
        MatcherAssert.assertThat(
            "did not store long value as numeric attribute",
            new Attributes().with(attr, number).get(attr).n(),
            Matchers.equalTo(String.valueOf(number))
        );
    }

    @Test
    void buildsWithIntegerValue() {
        final String attr = UUID.randomUUID().toString();
        final int number = new Random().nextInt();
        MatcherAssert.assertThat(
            "did not store integer value as numeric attribute",
            new Attributes().with(attr, number).get(attr).n(),
            Matchers.equalTo(String.valueOf(number))
        );
    }

    @Test
    void rejectsDirectPut() {
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> new Attributes().put(
                UUID.randomUUID().toString(),
                AttributeValue.builder().s("ü").build()
            )
        );
    }

    @Test
    void rejectsDirectRemove() {
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> new Attributes().remove(UUID.randomUUID().toString())
        );
    }

    @Test
    void rejectsDirectClear() {
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> new Attributes().clear()
        );
    }

    @Test
    void rejectsDirectPutAll() {
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> new Attributes().putAll(
                Collections.singletonMap(
                    UUID.randomUUID().toString(),
                    AttributeValue.builder().s("ö").build()
                )
            )
        );
    }

    @Test
    void retainsOnlyMatchingKeys() {
        final String kept = UUID.randomUUID().toString();
        MatcherAssert.assertThat(
            "did not retain the matching key",
            new Attributes()
                .with(kept, "ütf-vàl")
                .with(UUID.randomUUID().toString(), "öther")
                .only(Collections.singletonList(kept)),
            Matchers.hasKey(kept)
        );
    }

    @Test
    void mergesWithMapOfAttributes() {
        MatcherAssert.assertThat(
            "did not merge all map entries",
            new Attributes().with(
                new ArrayMap<String, AttributeValue>().with(
                    UUID.randomUUID().toString(),
                    AttributeValue.builder().s("ä").build()
                ).with(
                    UUID.randomUUID().toString(),
                    AttributeValue.builder().s("ö").build()
                )
            ).keySet(),
            Matchers.hasSize(2)
        );
    }

    @Test
    void convertsMultipleAttributesToExpectedKeys() {
        MatcherAssert.assertThat(
            "did not convert all attributes to expected keys",
            new Attributes()
                .with(UUID.randomUUID().toString(), "vàl-1")
                .with(UUID.randomUUID().toString(), "vàl-2")
                .asKeys().keySet(),
            Matchers.hasSize(2)
        );
    }

    @Test
    void equalsEquivalentMapsInBothDirections() {
        final Attributes attrs = new Attributes().with("id", "a").with("count", 2);
        final Iterable<Map<String, AttributeValue>> copies = Arrays.asList(
            new HashMap<>(attrs), new LinkedHashMap<>(attrs)
        );
        for (final Map<String, AttributeValue> copy : copies) {
            Assertions.assertAll(
                () -> Assertions.assertEquals(
                    attrs, copy, "Attributes must equal an equivalent map"
                ),
                () -> Assertions.assertEquals(copy, attrs, "Map equality must be symmetric"),
                () -> Assertions.assertTrue(
                    Collections.singletonList(copy).contains(attrs), "List lookup must work"
                )
            );
        }
    }

    @Test
    void equalsAnEmptyMap() {
        final Attributes attrs = new Attributes();
        final Map<String, AttributeValue> empty = Collections.emptyMap();
        Assertions.assertAll(
            () -> Assertions.assertEquals(attrs, empty, "An empty map must equal empty Attributes"),
            () -> Assertions.assertEquals(empty, attrs, "Empty map equality must be symmetric")
        );
    }

    @Test
    void usesTheMapHashCode() {
        final Attributes attrs = new Attributes().with("hash", "value");
        final Map<String, AttributeValue> copy = new HashMap<>(attrs);
        Assertions.assertAll(
            () -> Assertions.assertEquals(
                copy.hashCode(), attrs.hashCode(), "Map hash codes must agree"
            ),
            () -> Assertions.assertEquals(
                0, new Attributes().hashCode(), "Empty map hash code must be zero"
            ),
            () -> Assertions.assertTrue(
                new HashSet<>(Collections.singletonList(copy)).contains(attrs),
                "Set lookup must work"
            )
        );
    }

    @Test
    void distinguishesDifferentMaps() {
        final Attributes attrs = new Attributes().with("id", "a");
        final Map<String, AttributeValue> changed = new HashMap<>(attrs);
        changed.put("id", AttributeValue.builder().s("b").build());
        Assertions.assertAll(
            () -> Assertions.assertNotEquals(attrs, changed),
            () -> Assertions.assertNotEquals(changed, attrs),
            () -> Assertions.assertNotEquals(attrs, Collections.emptyMap()),
            () -> Assertions.assertNotEquals(
                attrs, Collections.singletonMap("other", attrs.get("id"))
            )
        );
    }

    @Test
    void doesNotConvertNonStringKeysToStrings() {
        final Attributes attrs = new Attributes().with("1", "a");
        final Map<Integer, AttributeValue> other = Collections.singletonMap(1, attrs.get("1"));
        final Map<?, AttributeValue> lookup = attrs;
        Assertions.assertAll(
            () -> Assertions.assertFalse(lookup.containsKey(1)),
            () -> Assertions.assertNull(lookup.get(1)),
            () -> Assertions.assertNotEquals(attrs, other),
            () -> Assertions.assertNotEquals(other, attrs)
        );
    }
}
