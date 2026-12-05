/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link ReflectionUtils}. */
class ReflectionUtilsTest {

  @Test
  void hasClassReturnsTrueForPresentClassAndFalseForMissingClass() {
    assertThat(ReflectionUtils.hasClass("java.lang.String")).isTrue();
    assertThat(ReflectionUtils.hasClass("io.openlineage.client.utils.NonExistentClass")).isFalse();
    assertThat(
            ReflectionUtils.hasClasses(
                "java.lang.String", "io.openlineage.client.utils.NonExistentClass"))
        .isFalse();
  }

  @Test
  void hasClassReturnsFalseWhenLinkageErrorOccurs() throws Exception {
    ClassLoader brokenClassLoader =
        new ClassLoader(ReflectionUtils.class.getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if ("com.example.BrokenClass".equals(name)) {
              throw new NoClassDefFoundError("Simulated missing transitive dependency");
            }
            if ("io.openlineage.client.utils.ReflectionUtils".equals(name)) {
              String resource = name.replace('.', '/') + ".class";
              try (InputStream is = getParent().getResourceAsStream(resource)) {
                if (is == null) {
                  throw new ClassNotFoundException(name);
                }
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                byte[] chunk = new byte[4096];
                int read = is.read(chunk);
                while (read != -1) {
                  buffer.write(chunk, 0, read);
                  read = is.read(chunk);
                }
                byte[] bytes = buffer.toByteArray();
                Class<?> defined = defineClass(name, bytes, 0, bytes.length);
                if (resolve) {
                  resolveClass(defined);
                }
                return defined;
              } catch (IOException e) {
                throw new ClassNotFoundException(name, e);
              }
            }
            return super.loadClass(name, resolve);
          }
        };

    Class<?> isolatedReflectionUtils =
        brokenClassLoader.loadClass("io.openlineage.client.utils.ReflectionUtils");
    Method hasClassMethod = isolatedReflectionUtils.getMethod("hasClass", String.class);
    Method hasClassesMethod = isolatedReflectionUtils.getMethod("hasClasses", String[].class);

    assertThat((Boolean) hasClassMethod.invoke(null, "com.example.BrokenClass")).isFalse();
    assertThat(
            (Boolean)
                hasClassesMethod.invoke(
                    null,
                    new Object[] {new String[] {"java.lang.String", "com.example.BrokenClass"}}))
        .isFalse();
  }
}
