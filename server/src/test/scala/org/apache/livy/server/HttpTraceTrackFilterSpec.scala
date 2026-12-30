/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.livy.server

import javax.servlet.FilterChain
import javax.servlet.http.{HttpServletRequest, HttpServletResponse}

import org.mockito.ArgumentMatchers.{anyString, eq => meq}
import org.mockito.Mockito.{inOrder, never, verify, when}
import org.scalatest.funspec.AnyFunSpec
import org.scalatestplus.mockito.MockitoSugar.mock

import org.apache.livy.LivyBaseUnitTestSuite

class HttpTraceTrackFilterSpec extends AnyFunSpec with LivyBaseUnitTestSuite {

  private case class FilterResult(
      request: HttpServletRequest,
      response: HttpServletResponse,
      chain: FilterChain)

  private val allowedMethods = "GET, POST, DELETE"

  private def runFilter(method: String, allowed: String = allowedMethods): FilterResult = {
    val request = mock[HttpServletRequest]
    val response = mock[HttpServletResponse]
    val chain = mock[FilterChain]
    when(request.getMethod).thenReturn(method)
    new HttpTraceTrackFilter(allowed).doFilter(request, response, chain)
    FilterResult(request, response, chain)
  }

  describe("HttpTraceTrackFilter") {

    (HttpTraceTrackFilter.DISALLOWED_METHODS + "TrAcE").foreach { method =>
      it(s"should reject $method with 405 Method Not Allowed and an Allow header") {
        val result = runFilter(method)
        val order = inOrder(result.response)
        order.verify(result.response).setHeader("Allow", allowedMethods)
        order.verify(result.response).sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
        verify(result.chain, never()).doFilter(result.request, result.response)
      }
    }

    it("should send the configured Allow value") {
      val result = runFilter("TRACE", "POST")
      verify(result.response).setHeader("Allow", "POST")
      verify(result.response).sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
    }

    Seq("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS").foreach { method =>
      it(s"should pass $method requests through to the next filter") {
        val result = runFilter(method)
        verify(result.chain).doFilter(result.request, result.response)
        verify(result.response, never()).sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
        verify(result.response, never()).setHeader(meq("Allow"), anyString())
      }
    }
  }
}
