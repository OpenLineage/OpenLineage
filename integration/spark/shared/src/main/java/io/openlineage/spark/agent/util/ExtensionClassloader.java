/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.spark.agent.util;

import java.io.IOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ExtensionClassloader extends ClassLoader {

  private final Set<ClassLoader> classLoaders = new LinkedHashSet<>();

  public ExtensionClassloader(Collection<ClassLoader> aclassLoaders) {
    aclassLoaders.stream().filter(Objects::nonNull).forEach(classLoaders::add);
  }

  @Override
  protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
    log.trace("Using multiple classloaders: {}", classLoaders);
    List<Throwable> failures = new ArrayList<>();
    for (ClassLoader cl : classLoaders) {
      try {
        Class<?> aClass = cl.loadClass(name);
        log.trace("Classloader {} successfully loaded a class: {}", cl, aClass);
        return aClass;
      } catch (LinkageError | Exception e) {
        // expected whenever a later classloader can see the class, or has a copy of it which links
        log.debug("Classloader {} failed to load {} class", cl, name);
        failures.add(e);
      }
    }
    ClassNotFoundException notFound = new ClassNotFoundException(name);
    failures.forEach(notFound::addSuppressed);
    // ServiceLoader replaces this exception with one which has no cause, so log it here
    log.warn("None of the classloaders {} could load {} class", classLoaders, name, notFound);
    throw notFound;
  }

  /**
   * Returns the resources of all classloaders, each one once. A classloader usually returns the
   * resources of its parent too, and the parent may be in the list as well.
   */
  @Override
  public Enumeration<URL> getResources(String name) {
    // keyed by the external form, since URL.equals may resolve host names
    Map<String, URL> resources = new LinkedHashMap<>();
    for (ClassLoader classLoader : classLoaders) {
      // skip only the failing classloader, so the others can still provide their resources
      try {
        Enumeration<URL> urls = classLoader.getResources(name);
        while (urls != null && urls.hasMoreElements()) {
          URL url = urls.nextElement();
          resources.putIfAbsent(url.toExternalForm(), url);
        }
      } catch (IOException | RuntimeException e) {
        log.warn("Skipping classloader {} which failed to list {} resources", classLoader, name, e);
      }
    }
    return Collections.enumeration(resources.values());
  }
}
