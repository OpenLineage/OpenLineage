/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.spark.agent.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import org.junit.jupiter.api.Test;

class ExtensionClassloaderTest {

  @Test
  void testLoadClassFallsThroughToNextClassloader() throws Exception {
    try (URLClassLoader empty = new URLClassLoader(new URL[0], null)) {
      ExtensionClassloader classloader =
          new ExtensionClassloader(Arrays.asList(empty, getClass().getClassLoader()));

      assertThat(classloader.loadClass(ExtensionClassloaderTest.class.getName()))
          .isSameAs(ExtensionClassloaderTest.class);
    }
  }

  @Test
  void testLoadClassFallsThroughLinkageError() throws Exception {
    // like a copy of the class compiled for a newer JDK
    ClassLoader incompatible =
        new ClassLoader(null) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) {
            throw new UnsupportedClassVersionError(name);
          }
        };
    ExtensionClassloader classloader =
        new ExtensionClassloader(Arrays.asList(incompatible, getClass().getClassLoader()));

    assertThat(classloader.loadClass(ExtensionClassloaderTest.class.getName()))
        .isSameAs(ExtensionClassloaderTest.class);
  }

  @Test
  void testLoadClassReportsEveryClassloaderFailure() throws Exception {
    try (URLClassLoader first = new URLClassLoader(new URL[0], null);
        URLClassLoader second = new URLClassLoader(new URL[0], null)) {
      ExtensionClassloader classloader = new ExtensionClassloader(Arrays.asList(first, second));

      assertThatThrownBy(() -> classloader.loadClass("com.example.Missing"))
          .isInstanceOf(ClassNotFoundException.class)
          .satisfies(e -> assertThat(e.getSuppressed()).hasSize(2));
    }
  }

  @Test
  void testGetResourcesSkipsClassloaderWhichFails() throws Exception {
    String resource = ExtensionClassloaderTest.class.getName().replace('.', '/') + ".class";
    try (URLClassLoader failing =
            new URLClassLoader(new URL[0], null) {
              @Override
              public Enumeration<URL> getResources(String name) throws IOException {
                throw new IOException("cannot list " + name);
              }
            };
        URLClassLoader closed =
            new URLClassLoader(new URL[0], null) {
              @Override
              public Enumeration<URL> getResources(String name) {
                throw new IllegalStateException("closed");
              }
            };
        URLClassLoader broken =
            new URLClassLoader(new URL[0], null) {
              @Override
              public Enumeration<URL> getResources(String name) {
                return null;
              }
            }) {
      ExtensionClassloader classloader =
          new ExtensionClassloader(
              Arrays.asList(failing, closed, broken, null, getClass().getClassLoader()));

      assertThat(Collections.list(classloader.getResources(resource)))
          .containsExactly(getClass().getClassLoader().getResource(resource));
    }
  }

  @Test
  void testGetResourcesReturnsResourceOfSharedParentOnce() throws Exception {
    String resource = ExtensionClassloaderTest.class.getName().replace('.', '/') + ".class";
    ClassLoader parent = getClass().getClassLoader();
    try (URLClassLoader first = new URLClassLoader(new URL[0], parent);
        URLClassLoader second = new URLClassLoader(new URL[0], parent)) {
      ExtensionClassloader classloader =
          new ExtensionClassloader(Arrays.asList(parent, first, second));

      assertThat(Collections.list(classloader.getResources(resource)))
          .containsExactly(parent.getResource(resource));
    }
  }
}
